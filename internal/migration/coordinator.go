package migration

import (
	"encoding/binary"
	"errors"
	"fmt"
	"os"
	"sync"
	"sync/atomic"
	"time"

	"golang.org/x/sys/unix"

	"github.com/aasheesh/continuum/internal/protocol"
	"github.com/aasheesh/continuum/internal/reactor"
	"github.com/aasheesh/continuum/internal/session"
	"github.com/aasheesh/continuum/internal/telemetry"
)

var (
	ErrNoProgress    = errors.New("migration: no quiescable sessions but active count is nonzero")
	ErrCommitAmbiguous = errors.New("migration: commit acknowledged ambiguously")
)

type Coordinator struct {
	opts Options
	stats *telemetry.Server

	nextReactor int
	transferSeq atomic.Uint64

	mu            sync.Mutex
	pending       []reactor.Prepared
	pendingWave []waveBatch
	listenerCommitAttempted bool
	pendingReactor *reactor.Reactor
	listenerFD    int
	committed     int
	sentCommit    bool
	ambiguous     bool

	inProgress atomic.Bool
	trace *waveTrace // owned exclusively by Run
}

type Options struct {
	Reactors     []*reactor.Reactor
	Stats        *telemetry.Server
	BatchConns   int
	Workers int
	PipelinePrepare bool // bounded ordered PREPARE flight, no change to commit authority
	BatchBytes   int
	MaxOut       int
	SnapshotVersion uint16
}

func NewCoordinator(opts Options) *Coordinator {
	if os.Getenv("CONTINUUM_PIPELINE_PREPARE")=="1"{opts.PipelinePrepare=true}
	if opts.Workers<1 {opts.Workers=1}
	if opts.Workers>8 {opts.Workers=8}
	if opts.BatchConns <= 0 || opts.BatchConns > MaxFDsPerMsg {
		opts.BatchConns = 32
	}
	if opts.BatchBytes <= 0 || opts.BatchBytes > MaxRecord/2 {
		opts.BatchBytes = 256 << 10
	}
	if opts.MaxOut <= 0 {
		opts.MaxOut = 64 << 10
	}
	c := &Coordinator{opts: opts, stats: opts.Stats, listenerFD: -1}
	c.transferSeq.Store(uint64(time.Now().UnixNano()) &^ 0xfff)
	return c
}

func (c *Coordinator) InProgress() bool { return c.inProgress.Load() }
func (c *Coordinator) CommittedBatches() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.committed
}
func (c *Coordinator) SentCommit() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.sentCommit
}
func (c *Coordinator) Ambiguous() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.ambiguous
}

// TakeListener returns an uncommitted detached listener to the server so it
// can resume accepting. It returns -1 if the listener was already transferred
// or its fate is ambiguous.
func (c *Coordinator) TakeListener() int {
	c.mu.Lock()
	defer c.mu.Unlock()
	fd := c.listenerFD
	c.listenerFD = -1
	return fd
}

// RestorePending is called only after the joining process has been confirmed
// dead (waitpid). Until then its prepared descriptors may still exist, even if
// the control channel is broken, so this must not run.
func (c *Coordinator) RestorePending() error {
	c.mu.Lock()
	pending := c.pending
	r := c.pendingReactor
	wave := c.pendingWave
	c.pending = nil
	c.pendingWave = nil
	c.pendingReactor = nil
	c.mu.Unlock()
	var first error
	if len(pending)>0 {first=c.restoreOn(r,pending)}
	for _,g:=range wave {
		if err:=c.restoreOn(g.owner,g.prep);err!=nil && first==nil {first=err}
	}
	return first
}

// ClosePending fails closed: it closes local descriptors without restoring
// sessions, used when a peer cannot be confirmed dead.
func (c *Coordinator) ClosePending() {
	c.mu.Lock()
	pending := c.pending
	wave:=c.pendingWave
	c.pending=nil
	c.pendingWave=nil
	c.pendingReactor=nil
	c.mu.Unlock()
	for _,g:=range wave {pending=append(pending,g.prep...)}
	for i:=range pending {pending[i].Close()}
	if len(pending)>0 {
		c.mu.Lock()
		c.ambiguous=true
		c.mu.Unlock()
		c.stats.Counters.MigrationAmbiguous.Add(int64(len(pending)))
		c.stats.Counters.Quiescing.Add(-int64(len(pending)))
	}
}

func (c *Coordinator) setPhase(phase string, tid uint64, peerPID int, peerBuild string) {
	v := telemetry.MigrationView{
		InProgress: c.inProgress.Load(),
		Phase:      phase,
		TransferID: tid,
		PeerPID:    peerPID,
		PeerBuild:  peerBuild,
	}
	c.stats.SetMigration(v)
}

// Run migrates every connection, detaches and transfers the listener, then
// asks the new owner to take over. It is the only caller of the handoff
// protocol; the admin path cannot start a second upgrade concurrently.
func (c *Coordinator) Run(ctrl *Control, peerPID int, peerBuild string, detach func() (int, error)) error {
	if !c.inProgress.CompareAndSwap(false, true) {
		return errors.New("migration: upgrade already in progress")
	}
	defer func() {
		c.inProgress.Store(false)
	}()
	start := time.Now()
	if os.Getenv("CONTINUUM_TRACE_MIGRATION")=="1"{c.trace=newWaveTrace();defer func(){c.trace.report("coordinator");c.trace=nil}()}
	tid := c.transferSeq.Add(1) << 8
	c.setPhase("migrating-sessions", tid, peerPID, peerBuild)
	if c.opts.Workers>1 {
		// Old peers reply with the legacy status payload. Only use the
		// extended protocol after explicit capability confirmation.
		if err:=ctrl.Send(MsgStatus,tid,[]byte("wave1"),nil);err!=nil{return err}
		typ,got,payload,fds,err:=ctrl.Recv()
		CloseFDs(fds)
		if err!=nil{return err}
		if typ!=MsgStatusReply || got!=tid || len(payload)<9 {return errors.New("invalid migration capability reply")}
		if len(payload)!=10 || payload[9]!=1 {c.opts.Workers=1}
		tid+=2
	}

	// Phase 1: migrate until no active sessions remain. New clients may still
	// arrive on the V1 listener during this loop and are picked up naturally.
	for {
		active := c.totalActive()
		if active == 0 {
			break
		}
		if err := c.migrateOneBatch(ctrl, &tid, peerPID, peerBuild); err != nil {
			return err
		}
	}

	// Phase 2: stop accepting in V1, then sweep any connections accepted just
	// before the listener was detached. The listener's kernel backlog is
	// preserved for the new owner.
	c.setPhase("detaching-listener", tid, peerPID, peerBuild)
	fd, err := detach()
	if err != nil {
		return fmt.Errorf("migration: detach listener: %w", err)
	}
	c.mu.Lock()
	c.listenerFD = fd
	c.mu.Unlock()

	for {
		c.barrier()
		active := c.totalActive()
		if active == 0 {
			break
		}
		if err := c.migrateOneBatch(ctrl, &tid, peerPID, peerBuild); err != nil {
			return err
		}
	}

	// Phase 3: transfer the listener with its own prepare/commit handshake.
	c.setPhase("transferring-listener", tid, peerPID, peerBuild)
	c.mu.Lock()
	listenFD := c.listenerFD
	c.listenerFD = -1
	c.mu.Unlock()
	if listenFD < 0 {
		return errors.New("migration: listener fd missing")
	}
	ltid := tid + 1
	if err := c.transferListener(ctrl, ltid, listenFD); err != nil {
		// If COMMIT_LISTENER was sent, the listener may already belong to V2.
		// Never reuse a listener whose commit is ambiguous.
		if c.ListenerCommitAttempted(){closeFD(listenFD)}else{
			c.mu.Lock()
			c.listenerFD=listenFD
			c.mu.Unlock()
		}
		return err
	}
	closeFD(listenFD)
	c.stats.Counters.ListenerTransfers.Add(1)
	c.setPhase("requesting-shutdown", tid, peerPID, peerBuild)

	// Carry the real handoff distribution and migration counters across the
	// process boundary. Without this, the successor's final report would show
	// a zero-cost migration. A metrics failure is not allowed to block the
	// handoff itself.
	_ = c.sendMetrics(ctrl)

	// Phase 4: the old owner stops serving. ACTIVE was acknowledged for every
	// connection and the listener, so no local session remains.
	if err := ctrl.Send(MsgShutdown, tid+2, nil, nil); err != nil {
		return fmt.Errorf("migration: send shutdown: %w", err)
	}
	typ, _, payload, fds, err := ctrl.Recv()
	if err != nil {
		return fmt.Errorf("migration: await shutdown ack: %w", err)
	}
	CloseFDs(fds)
	if typ != MsgShutdownAck {
		return fmt.Errorf("migration: expected shutdown ack, got %d: %s", typ, string(payload))
	}
	v := telemetry.MigrationView{
		InProgress:   false,
		Phase:        "complete",
		TransferID:   tid,
		PeerPID:      peerPID,
		PeerBuild:    peerBuild,
		ListenerDone: true,
		StartedAt:    start.UTC().Format(time.RFC3339Nano),
		DurationNs:   time.Since(start).Nanoseconds(),
	}
	c.stats.SetMigration(v)
	return nil
}

func (c *Coordinator) totalActive() int64 {
	var n int64
	for _, r := range c.opts.Reactors {
		n += r.Active()
	}
	return n
}

// barrier orders all previously enqueued reactor commands (including accept
// admissions delivered by the acceptor) before the caller decides that a
// process has no remaining connections. Without this, an accepted fd still in
// a reactor command queue could be missed by the final listener handoff.
func (c *Coordinator) barrier() {
	for _, r := range c.opts.Reactors {
		r.Barrier()
	}
}

func (c *Coordinator) migrateOneBatch(ctrl *Control, tid *uint64, peerPID int, peerBuild string) error {
	if c.opts.Workers>1 {return c.migrateWave(ctrl,tid,peerPID,peerBuild)}
	// Choose a reactor with active sessions and quiesce a bounded batch.
	var prep []reactor.Prepared
	var owner *reactor.Reactor
	for attempts := 0; attempts < len(c.opts.Reactors)*2; attempts++ {
		r := c.opts.Reactors[c.nextReactor%len(c.opts.Reactors)]
		c.nextReactor++
		if r.Active() == 0 {
			continue
		}
		p, _, err := r.Quiesce(c.opts.BatchConns, c.opts.BatchBytes)
		if err != nil {
			return fmt.Errorf("migration: quiesce reactor %d: %w", r.ID(), err)
		}
		if len(p) > 0 {
			prep = p
			owner = r
			break
		}
	}
	if len(prep) == 0 {
		// Sessions may have closed concurrently; re-check the total next loop.
		return nil
	}
	c.stats.Counters.Quiescing.Add(int64(len(prep)))
	c.mu.Lock()
	c.pending = prep
	c.pendingReactor = owner
	c.sentCommit = false
	c.mu.Unlock()

	batchID := *tid
	*tid += 2
	c.setPhase("preparing", batchID, peerPID, peerBuild)
	fds := make([]int, len(prep))
	snaps := make([][]byte, len(prep))
	var bytes int
	for i := range prep {
		fds[i] = prep[i].FD
		snaps[i] = prep[i].Snapshot
		bytes += len(snaps[i])
	}
	payload, err := EncodePrepare(snaps)
	if err != nil {
		c.failPreCommit(ctrl, batchID, owner, err)
		return err
	}
	if err := ctrl.Send(MsgPrepare, batchID, payload, fds); err != nil {
		c.failPreCommit(ctrl, batchID, owner, err)
		return fmt.Errorf("migration: send prepare: %w", err)
	}
	c.stats.Counters.MigrationBytes.Add(int64(bytes))
	if err := c.awaitPrepared(ctrl, batchID); err != nil {
		c.failPreCommit(ctrl, batchID, owner, err)
		return err
	}
	c.setPhase("committing", batchID, peerPID, peerBuild)
	c.mu.Lock()
	c.sentCommit=true
	c.mu.Unlock()
	if err := ctrl.Send(MsgCommit, batchID, nil, nil); err != nil {
		// COMMIT may or may not have reached the peer. Once this send is
		// attempted, the old snapshot must never be restored.
		c.failCommitted(batchID, err)
		return err
	}
	c.mu.Lock()
	c.sentCommit = true
	c.mu.Unlock()
	if err := c.awaitActive(ctrl, batchID); err != nil {
		c.failCommitted(batchID, err)
		return err
	}
	now := monoNow()
	for i := range prep {
		c.stats.Handoff.Observe(now - prep[i].QuiesceStart)
		prep[i].Close()
	}
	c.stats.Batch.Observe(now - prep[0].QuiesceStart)
	c.stats.Counters.MigrationBatches.Add(1)
	c.stats.Counters.MigrationConns.Add(int64(len(prep)))
	c.stats.Counters.MigratedOut.Add(int64(len(prep)))
	c.stats.Counters.Quiescing.Add(-int64(len(prep)))
	c.mu.Lock()
	c.pending = nil
	c.pendingReactor = nil
	c.sentCommit = false
	c.committed++
	c.mu.Unlock()
	return nil
}

func (c *Coordinator) awaitPrepared(ctrl *Control, tid uint64) error {
	typ, rtid, payload, fds, err := ctrl.Recv()
	CloseFDs(fds)
	if err != nil {
		return fmt.Errorf("migration: await prepared: %w", err)
	}
	if rtid != tid {
		return fmt.Errorf("migration: prepared transfer id %d != %d", rtid, tid)
	}
	if typ == MsgError {
		return fmt.Errorf("migration: peer error: %s", string(payload))
	}
	if typ != MsgPrepared {
		return fmt.Errorf("migration: expected prepared, got %d", typ)
	}
	res, detail, err := DecodeAck(payload)
	if err != nil {
		return err
	}
	if res != ResultOK {
		return fmt.Errorf("migration: peer rejected prepare (%d): %s", res, detail)
	}
	return nil
}

func (c *Coordinator) awaitActive(ctrl *Control, tid uint64) error {
	typ, rtid, payload, fds, err := ctrl.Recv()
	CloseFDs(fds)
	if err != nil {
		return fmt.Errorf("migration: await active: %w", err)
	}
	if rtid != tid {
		return fmt.Errorf("migration: active transfer id %d != %d", rtid, tid)
	}
	if typ == MsgError {
		return fmt.Errorf("migration: peer error during commit: %s", string(payload))
	}
	if typ != MsgActive {
		return fmt.Errorf("migration: expected active, got %d", typ)
	}
	if len(payload) >= 8 {
		active := int64(binary.LittleEndian.Uint64(payload[:8]))
		c.mu.Lock()
		c.stats.SetMigration(telemetry.MigrationView{
			InProgress: true,
			Phase:      "active",
			TransferID: tid,
			PeerActive: active,
		})
		c.mu.Unlock()
	}
	return nil
}

// failPreCommit attempts the safe abort handshake. If the peer cannot confirm
// the abort, descriptors stay quiesced until the caller proves the peer dead.
func (c *Coordinator) failPreCommit(ctrl *Control, tid uint64, owner *reactor.Reactor, cause error) {
	_ = ctrl.Send(MsgAbort, tid, nil, nil)
	typ, rtid, _, fds, err := ctrl.Recv()
	CloseFDs(fds)
	if err == nil && typ == MsgAborted && rtid == tid {
		if rerr := c.RestorePending(); rerr != nil {
			c.stats.Counters.MigrationAmbiguous.Add(1)
		}
		c.stats.Counters.MigrationAborts.Add(1)
		return
	}
	c.stats.Counters.MigrationAborts.Add(1)
	// Leave c.pending intact. The server must kill and reap the child before
	// calling RestorePending, or call ClosePending if it cannot.
}

func (c *Coordinator) failCommitted(tid uint64, cause error) {
	c.mu.Lock()
	pending := c.pending
	c.pending = nil
	c.pendingReactor = nil
	c.ambiguous = true
	c.mu.Unlock()
	for i := range pending {
		pending[i].Close()
	}
	c.stats.Counters.MigrationAmbiguous.Add(int64(len(pending)))
	c.stats.Counters.Quiescing.Add(-int64(len(pending)))
}

func (c *Coordinator) restoreOn(r *reactor.Reactor, pending []reactor.Prepared) error {
	if r == nil {
		return errors.New("migration: no owner for pending snapshots")
	}
	adopted := make([]reactor.Adopted, 0, len(pending))
	for i := range pending {
		st, err := session.Decode(pending[i].Snapshot, protocol.MaxFrame, c.opts.MaxOut, protocol.Version)
		if err != nil {
			for j := range adopted {
				adopted[j].Close()
			}
			for j := i; j < len(pending); j++ {
				pending[j].Close()
			}
			return err
		}
		adopted = append(adopted, reactor.Adopted{FD: pending[i].FD, State: st})
		pending[i].FD = -1
	}
	if err := r.Restore(adopted); err != nil {
		for j := range adopted {
			adopted[j].Close()
		}
		return err
	}
	c.stats.Counters.Quiescing.Add(-int64(len(adopted)))
	return nil
}

func (c *Coordinator) transferListener(ctrl *Control, tid uint64, fd int) error {
	if err := ctrl.Send(MsgPrepareListener, tid, nil, []int{fd}); err != nil {
		return fmt.Errorf("migration: prepare listener: %w", err)
	}
	typ, rtid, payload, fds, err := ctrl.Recv()
	CloseFDs(fds)
	if err != nil {
		return fmt.Errorf("migration: await listener prepared: %w", err)
	}
	if typ == MsgError {
		return fmt.Errorf("migration: listener prepare rejected: %s", string(payload))
	}
	if typ != MsgListenerPrepared || rtid != tid {
		return fmt.Errorf("migration: unexpected listener prepared reply type=%d tid=%d", typ, rtid)
	}
	c.mu.Lock()
	c.listenerCommitAttempted=true
	c.mu.Unlock()
	if err := ctrl.Send(MsgCommitListener, tid, nil, nil); err != nil {
		return fmt.Errorf("migration: commit listener: %w", err)
	}
	typ, rtid, payload, fds, err = ctrl.Recv()
	CloseFDs(fds)
	if err != nil {
		return fmt.Errorf("migration: await listener active: %w", err)
	}
	if typ == MsgError {
		return fmt.Errorf("migration: listener activation failed: %s", string(payload))
	}
	if typ != MsgListenerActive || rtid != tid {
		return fmt.Errorf("migration: unexpected listener active reply type=%d tid=%d", typ, rtid)
	}
	return nil
}

func closeFD(fd int) {
	if fd >= 0 {
		_ = unix.Close(fd)
	}
}

func monoNow() int64 {
	var ts unix.Timespec
	if err := unix.ClockGettime(unix.CLOCK_MONOTONIC, &ts); err != nil {
		return time.Now().UnixNano()
	}
	return ts.Nano()
}

func (c *Coordinator) ListenerCommitAttempted() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.listenerCommitAttempted
}
