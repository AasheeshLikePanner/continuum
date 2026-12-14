package migration

import (
	"encoding/binary"
	"fmt"
	"os"
	"sync"
	"time"

	"golang.org/x/sys/unix"

	"github.com/aasheesh/continuum/internal/protocol"
	"github.com/aasheesh/continuum/internal/reactor"
	"github.com/aasheesh/continuum/internal/session"
	"github.com/aasheesh/continuum/internal/telemetry"
)

// AgentOptions configures the receiving side of a planned upgrade.
type AgentOptions struct {
	Reactors     []*reactor.Reactor
	Stats        *telemetry.Server
	MaxOut       int
	MaxPrepared  int64 // bytes of prepared snapshots
	Backlog      int
	RCVBuf       int
	SNDBuf       int
	FaultDieAt   string // test-only: prepare-received | prepared | commit-received | active
	OnListener   func(*reactor.Acceptor)
}

// PREPARE decodes directly into the eventual reactor command. Until
// irrevocable COMMIT, this slice owns every descriptor and performs no I/O.
type preparedBatch struct {
	entries []reactor.Adopted
	bytes int
}
func (b *preparedBatch) close(){
	for i:=range b.entries{b.entries[i].Close()}
	b.entries=nil
}

// Agent validates prepared state, refuses all application I/O until COMMIT,
// then activates sessions in bounded reactor installs and acknowledges ACTIVE.
type Agent struct {
	opts AgentOptions

	prepared     map[uint64]*preparedBatch
	preparedBytes int64
	committed    map[uint64]int64
	committedOrder []uint64

	listenerFD   int
	listenerActive bool
	acceptor     *reactor.Acceptor
	nextReactor  int

	promoted bool
	hasCommit bool
	trace *waveTrace
}

func NewAgent(opts AgentOptions) *Agent {
	if opts.MaxPrepared <= 0 {
		opts.MaxPrepared = 32 << 20
	}
	if opts.Backlog <= 0 {
		opts.Backlog = 65535
	}
	return &Agent{
		opts:      opts,
		prepared:  make(map[uint64]*preparedBatch),
		committed: make(map[uint64]int64),
		listenerFD: -1,
	}
}

func (a *Agent) Promoted() bool { return a.promoted }

func (a *Agent) activeCount() int64 {
	var n int64
	for _, r := range a.opts.Reactors {
		n += r.Active()
	}
	return n
}

func (a *Agent) setView(phase string, tid uint64) {
	a.opts.Stats.SetMigration(telemetry.MigrationView{
		InProgress: !a.promoted,
		Phase:      phase,
		TransferID: tid,
		PeerActive: a.activeCount(),
	})
}

// Serve processes control records until SHUTDOWN. Any fatal validation or
// adoption error returns to the server, which exits rather than running a
// partially initialized owner.
func (a *Agent) Serve(ctrl *Control) error {
	defer a.closePrepared()
	if os.Getenv("CONTINUUM_TRACE_MIGRATION")=="1"{a.trace=newWaveTrace();defer func(){a.trace.report("successor");a.trace=nil}()}
	for {
		typ, tid, payload, fds, err := ctrl.Recv()
		if err != nil {
			return fmt.Errorf("agent: control receive: %w", err)
		}
		switch typ {
		case MsgPrepare:
			if a.opts.FaultDieAt == "prepare-received" {
				// Simulates a successor crash before it can validate or
				// acknowledge PREPARE. The parent must abort and restore its
				// still-quiesced sessions after reaping this process.
				os.Exit(69)
			}
			if err := a.handlePrepare(ctrl, tid, payload, fds); err != nil {
				a.setView("rejected", tid)
				return err
			}
			if a.opts.FaultDieAt == "prepared" {
				os.Exit(70)
			}
		case MsgCommit:
			CloseFDs(fds)
			if a.opts.FaultDieAt == "commit-received" {
				os.Exit(71)
			}
			if err := a.handleCommit(ctrl, tid); err != nil {
				a.setView("commit-failed", tid)
				return err
			}
			if a.opts.FaultDieAt == "active" {
				os.Exit(72)
			}
		case MsgCommitWave:
			CloseFDs(fds)
			if err:=a.handleCommitWave(ctrl,tid,payload);err!=nil{return err}
		case MsgAbort:
			CloseFDs(fds)
			a.handleAbort(ctrl, tid)
		case MsgPrepareListener:
			if err := a.handlePrepareListener(ctrl, tid, fds); err != nil {
				return err
			}
		case MsgCommitListener:
			CloseFDs(fds)
			if err := a.handleCommitListener(ctrl, tid); err != nil {
				return err
			}
		case MsgShutdown:
			CloseFDs(fds)
			if err := ctrl.Send(MsgShutdownAck, tid, nil, nil); err != nil {
				return err
			}
			a.promoted = true
			a.setView("complete", tid)
			return nil
		case MsgMetrics:
			CloseFDs(fds)
			if err := a.mergeMetrics(payload); err != nil {
				return err
			}
		case MsgStatus:
			CloseFDs(fds)
			_ = a.sendStatus(ctrl, tid, string(payload)=="wave1")
		case MsgError:
			CloseFDs(fds)
			return fmt.Errorf("agent: peer error: %s", string(payload))
		default:
			CloseFDs(fds)
			_ = ctrl.Send(MsgError, tid, []byte(fmt.Sprintf("unexpected message %d", typ)), nil)
			return fmt.Errorf("agent: unexpected message %d", typ)
		}
	}
}

func (a *Agent) handlePrepare(ctrl *Control, tid uint64, payload []byte, fds []int) error {
	if existing, ok := a.prepared[tid]; ok {
		// Duplicate PREPARE must not create a second session or leak the new
		// descriptors. Re-acknowledge the already prepared transfer.
		CloseFDs(fds)
		_ = existing
		return a.sendPrepared(ctrl, tid, ResultOK, "")
	}
	if len(a.committed) > 0 && a.opts.FaultDieAt != "allow-concurrent" {
		// The protocol is sequential; a prepare arriving while another batch
		// is prepared or committed is a peer bug. Reject rather than build a
		// second ownership state machine.
		if _, dup := a.committed[tid]; dup {
			CloseFDs(fds)
			return a.sendPrepared(ctrl, tid, ResultOK, "")
		}
	}
	if len(a.prepared) >= 8 {
		CloseFDs(fds)
		return a.sendPrepared(ctrl, tid, ResultBusy, "another transfer is prepared")
	}
	snaps, err := DecodePrepare(payload)
	if err != nil {
		CloseFDs(fds)
		_ = a.sendPrepared(ctrl, tid, ResultReject, err.Error())
		return nil
	}
	if len(snaps) != len(fds) {
		CloseFDs(fds)
		_ = a.sendPrepared(ctrl, tid, ResultReject, "fd count does not match snapshot count")
		return nil
	}
	if len(snaps) == 0 {
		CloseFDs(fds)
		_ = a.sendPrepared(ctrl, tid, ResultReject, "empty transfer")
		return nil
	}
	entries := make([]reactor.Adopted, 0, len(snaps))
	seen := make(map[uint64]struct{}, len(snaps))
	var total int64
	for i := range snaps {
		st, err := session.Decode(snaps[i], protocol.MaxFrame, a.opts.MaxOut, protocol.Version)
		if err != nil {
			CloseFDs(fds)
			_ = a.sendPrepared(ctrl, tid, ResultReject, "snapshot: "+err.Error())
			return nil
		}
		if _, dup := seen[st.SessionID]; dup {
			CloseFDs(fds)
			_ = a.sendPrepared(ctrl, tid, ResultReject, "duplicate session in batch")
			return nil
		}
		seen[st.SessionID] = struct{}{}
		total += int64(len(snaps[i]))
		entries = append(entries,reactor.Adopted{FD:fds[i],State:st})
	}
	if a.preparedBytes+total > a.opts.MaxPrepared {
		CloseFDs(fds)
		return a.sendPrepared(ctrl, tid, ResultBusy, "prepared byte budget exhausted")
	}
	a.prepared[tid] = &preparedBatch{entries:entries,bytes:int(total)}
	a.preparedBytes += total
	a.setView("prepared", tid)
	return a.sendPrepared(ctrl, tid, ResultOK, "")
}

func (a *Agent) sendPrepared(ctrl *Control, tid uint64, result uint16, detail string) error {
	return ctrl.Send(MsgPrepared, tid, EncodeAck(result, detail), nil)
}

func (a *Agent) handleCommit(ctrl *Control, tid uint64) error {
	if active, ok := a.committed[tid]; ok {
		// Idempotent duplicate COMMIT: re-announce ACTIVE, never re-activate.
		payload := make([]byte, 8)
		binary.LittleEndian.PutUint64(payload, uint64(active))
		return ctrl.Send(MsgActive, tid, payload, nil)
	}
	b, ok := a.prepared[tid]
	if !ok {
		return ctrl.Send(MsgError, tid, []byte("commit for unknown transfer"), nil)
	}
	a.setView("activating", tid)
	a.hasCommit=true
	// Commit is irrevocable from here. Activation failures are fail-closed:
	// the process exits and the kernel closes every descriptor.
	err := a.activate(b)
	delete(a.prepared, tid)
	a.preparedBytes -= int64(b.bytes)
	if err != nil {
		return err
	}
	active := a.activeCount()
	a.committed[tid] = active
	a.committedOrder = append(a.committedOrder, tid)
	if len(a.committedOrder) > 64 {
		delete(a.committed, a.committedOrder[0])
		a.committedOrder = a.committedOrder[1:]
	}
	payload := make([]byte, 8)
	binary.LittleEndian.PutUint64(payload, uint64(active))
	a.setView("active", tid)
	return ctrl.Send(MsgActive, tid, payload, nil)
}

func (a *Agent) activate(b *preparedBatch) error {
	n := len(a.opts.Reactors)
	if n == 0 {
		n:=len(b.entries);b.close()
		return fmt.Errorf("agent: no reactors to adopt %d sessions", n)
	}
	// A prepare batch came from exactly one old reactor. Install the whole
	// batch into one new reactor chosen round-robin: one cross-thread command
	// instead of one per reactor, while batches still spread evenly.
	r := a.nextReactor % n
	a.nextReactor = (a.nextReactor + 1) % n
	return a.activateOn(b,a.opts.Reactors[r])
}

func (a *Agent) activateOn(b *preparedBatch,r *reactor.Reactor) error {
	batch:=b.entries
	b.entries=nil // the reactor command owns the descriptors, including on failure.
	if err := r.Adopt(batch); err != nil {
		// The reactor closed what it had adopted; close anything it did not.
		for i := range batch {
			if batch[i].FD >= 0 {
				_ = unix.Close(batch[i].FD)
			}
		}
		return fmt.Errorf("agent: adopt batch: %w", err)
	}
	return nil
}

func (a *Agent) handleAbort(ctrl *Control, tid uint64) {
	if _,ok:=a.committed[tid];ok {
		_ = ctrl.Send(MsgError,tid,[]byte("cannot abort committed batch"),nil)
		return
	}
	if b, ok := a.prepared[tid]; ok {
		b.close()
		delete(a.prepared, tid)
		a.preparedBytes -= int64(b.bytes)
	}
	_ = ctrl.Send(MsgAborted, tid, nil, nil)
}

func (a *Agent) handlePrepareListener(ctrl *Control, tid uint64, fds []int) error {
	if a.listenerActive {
		CloseFDs(fds)
		return ctrl.Send(MsgListenerPrepared, tid, nil, nil)
	}
	if a.listenerFD >= 0 {
		CloseFDs(fds)
		return ctrl.Send(MsgError, tid, []byte("listener already prepared"), nil)
	}
	if len(fds) != 1 {
		CloseFDs(fds)
		return ctrl.Send(MsgError, tid, []byte("listener prepare requires exactly one fd"), nil)
	}
	_ = unix.SetNonblock(fds[0], true)
	a.listenerFD = fds[0]
	return ctrl.Send(MsgListenerPrepared, tid, nil, nil)
}

func (a *Agent) handleCommitListener(ctrl *Control, tid uint64) error {
	if a.listenerActive {
		return ctrl.Send(MsgListenerActive, tid, nil, nil)
	}
	if a.listenerFD < 0 {
		return ctrl.Send(MsgError, tid, []byte("no prepared listener"), nil)
	}
	acc, err := reactor.NewAcceptor(a.listenerFD, a.opts.Reactors, a.opts.Stats, a.opts.Backlog, a.opts.RCVBuf, a.opts.SNDBuf)
	if err != nil {
		return fmt.Errorf("agent: activate listener: %w", err)
	}
	a.listenerFD = -1
	a.acceptor = acc
	acc.Start()
	a.listenerActive = true
	a.hasCommit=true
	if a.opts.OnListener != nil {
		a.opts.OnListener(acc)
	}
	// Give the acceptor a chance to fail its first epoll_ctl before claiming
	// the listener is active.
	time.Sleep(time.Millisecond)
	return ctrl.Send(MsgListenerActive, tid, nil, nil)
}

func (a *Agent) sendStatus(ctrl *Control, tid uint64, capability bool) error {
	var phase uint8
	if _, ok := a.prepared[tid]; ok {
		phase = 1
	} else if _, ok := a.committed[tid]; ok {
		phase = 2
	}
	b := []byte{phase}
	b = binary.LittleEndian.AppendUint64(b, uint64(a.activeCount()))
	if capability && a.opts.FaultDieAt=="" {b=append(b,1)}
	return ctrl.Send(MsgStatusReply, tid, b, nil)
}

func (a *Agent) closePrepared() {
	for tid, b := range a.prepared {
		b.close()
		delete(a.prepared, tid)
	}
	if a.listenerFD >= 0 {
		_ = unix.Close(a.listenerFD)
		a.listenerFD = -1
	}
}

// Acceptor exposes the active listener for server wiring.
func (a *Agent) Acceptor() *reactor.Acceptor { return a.acceptor }

func (a *Agent) HasCommit() bool {return a.hasCommit}

func (a *Agent) handleCommitWave(ctrl *Control,tid uint64,payload []byte) error {
	ids,err:=decodeWave(payload)
	if err!=nil{return err}
	if len(a.opts.Reactors)==0{return fmt.Errorf("agent: no reactors")}
	groups:=make([]*preparedBatch,len(ids))
	targets:=make([]*reactor.Reactor,len(ids))
	// Validate the entire commit record before activating any group.
	for i,id:=range ids{
		g,ok:=a.prepared[id]
		if !ok{return fmt.Errorf("agent: unknown wave batch %d",id)}
		groups[i]=g
		targets[i]=a.opts.Reactors[(a.nextReactor+i)%len(a.opts.Reactors)]
	}
	a.nextReactor=(a.nextReactor+len(ids))%len(a.opts.Reactors)
	a.hasCommit=true
	a.setView("activating-wave",tid)
	started:=monoNow()
	n:=0
	if a.trace!=nil{for _,g:=range groups{n+=len(g.entries)}}
	var wg sync.WaitGroup
	errs:=make([]error,len(ids))
	for i:=range ids{
		wg.Add(1)
		go func(i int){defer wg.Done();errs[i]=a.activateOn(groups[i],targets[i])}(i)
	}
	wg.Wait()
	if a.trace!=nil{a.trace.observe(n,0,0,monoNow()-started,0)}
	var first error
	for i,id:=range ids{
		delete(a.prepared,id)
		a.preparedBytes-=int64(groups[i].bytes)
		if errs[i]!=nil{
			if first==nil{first=errs[i]}
		}else{
			a.committed[id]=a.activeCount()
			a.committedOrder=append(a.committedOrder,id)
		}
	}
	for len(a.committedOrder)>64{
		delete(a.committed,a.committedOrder[0])
		a.committedOrder=a.committedOrder[1:]
	}
	if first!=nil{return first}
	a.setView("active-wave",tid)
	return ctrl.Send(MsgActiveWave,tid,payload,nil)
}
