package reactor

import (
	"errors"
	"fmt"
	"os"
	"strings"
	"sync/atomic"
	"time"

	"golang.org/x/sys/unix"

	"github.com/aasheesh/continuum/internal/monotime"
	"github.com/aasheesh/continuum/internal/session"
	"github.com/aasheesh/continuum/internal/telemetry"
)

const (
	// default opaque socket identity option (SO_COOKIE is 57 on Linux).
	soCookie = 57

	epollEvents = unix.EPOLLIN | unix.EPOLLOUT | unix.EPOLLRDHUP | unix.EPOLLET
)

// Config is immutable after a reactor starts.
type Config struct {
	ID             int
	Build          string
	PID            uint32
	Incarnation    uint32
	SnapshotVersion uint16

	IntervalNanos int64
	PayloadBytes  int

	MaxOut          int
	OutHigh         int
	GlobalQueuedMax int64

	ReadBudget  int
	WriteBudget int
	MaxFrames   int
	ScratchSize int
	DeferTraffic bool // benchmark-only: arm after establishment
	ShortRead bool // opt-in stream short-read optimization
	DynamicWriteInterest bool // opt-in: EPOLLOUT only after EAGAIN
	BatchHotCounters bool // opt-in reactor-local accounting
	BucketTimers bool // opt-in bounded 1ms deadline buckets
	IndexedSessions bool // direct token-slot lookup with dense active iteration
	CombineDueData bool // ACK and already-due DATA share one TCP write
	SnapshotArena bool // bounded batch-local snapshot backing storage
}

func (c *Config) defaults() {
	if c.IntervalNanos <= 0 {
		c.IntervalNanos = int64(time.Second)
	}
	if c.PayloadBytes <= 0 || c.PayloadBytes > 16*1024 {
		c.PayloadBytes = 128
	}
	if c.MaxOut <= 0 {
		c.MaxOut = 64 * 1024
	}
	if c.OutHigh <= 0 || c.OutHigh >= c.MaxOut {
		c.OutHigh = c.MaxOut * 3 / 4
	}
	if c.GlobalQueuedMax <= 0 {
		c.GlobalQueuedMax = 256 << 20
	}
	if c.ReadBudget <= 0 {
		c.ReadBudget = 256 << 10
	}
	if c.WriteBudget <= 0 {
		c.WriteBudget = 256 << 10
	}
	if c.MaxFrames <= 0 {
		c.MaxFrames = 512
	}
	if c.ScratchSize < 32*1024 {
		c.ScratchSize = 64 * 1024
	}
	if c.SnapshotVersion == 0 {
		c.SnapshotVersion = session.SnapshotVersion
	}
}

// Reactor owns a set of sessions and the only epoll instance that may perform
// their I/O. Runtime state is deliberately not exported: callers can add,
// quiesce, adopt, drain and count sessions, but cannot touch an fd.
type Reactor struct {
	cfg   Config
	epfd  int
	wakeFD int
	stats *telemetry.Server

	cmds     chan command
	stop     atomic.Bool
	started  chan struct{}
	startErr error
	threadID atomic.Int64
	threadCPU atomic.Int64
	done     chan struct{}
	loopErr  atomic.Value // error

	sessions  sessionTable
	freeSlots []uint32
	nextSlot  uint32
	nextGen   uint64

	ready     []uint64
	readyHead int
	timers    timerHeap
	buckets bucketTimers
	// budgetPaused holds sessions whose reads were stopped by the global
	// queued-bytes budget. Edge-triggered epoll will not report the bytes that
	// are already buffered again, so these sessions must be re-armed when the
	// budget recovers or their pending input (and its ACK) waits forever.
	budgetPaused []uint64

	scratch  []byte
	frameBuf []byte
	// Independent of frameBuf: AppendFrame copies these bytes before reuse.
	controlBuf [42 + 256]byte // largest valid control payload: WELCOME + build

	hot hotCounters // reactor-owned, published between bounded rounds
	trafficArmed bool // reactor-owned
	active atomic.Int64
}

type commandKind uint8

const (
	cmdAddBatch commandKind = iota + 1
	cmdQuiesce
	cmdAdopt
	cmdRestore
	cmdDrain
	cmdStop
	cmdBarrier
	cmdView
	cmdArmTraffic
	cmdSocketMemory
)

type command struct {
	kind commandKind

	add     []NewConn
	adopt   []Adopted
	n       int
	maxSize int

	reply chan any
}

// NewConn is a freshly accepted socket being admitted to a reactor.
type NewConn struct {
	FD        int
	SessionID uint64
	ClientID  [16]byte
}

type quiesceResult struct {
	prepared []Prepared
	active   int
	err      error
}

// View is a consistent snapshot of reactor-local workload.
type View struct {
	ID     int
	Active int64
	Ready  int
	Timers int
}

func New(cfg Config, stats *telemetry.Server) (*Reactor, error) {
	cfg.defaults()
	cfg.ShortRead = cfg.ShortRead || os.Getenv("CONTINUUM_SHORT_READ") == "1"
	cfg.DynamicWriteInterest = cfg.DynamicWriteInterest || os.Getenv("CONTINUUM_DYNAMIC_OUT") == "1"
	cfg.BatchHotCounters=cfg.BatchHotCounters||os.Getenv("CONTINUUM_BATCH_COUNTERS")=="1"
	cfg.BucketTimers=cfg.BucketTimers||os.Getenv("CONTINUUM_BUCKET_TIMERS")=="1"
	cfg.IndexedSessions=cfg.IndexedSessions||os.Getenv("CONTINUUM_INDEXED_SESSIONS")=="1"
	cfg.CombineDueData=cfg.CombineDueData||os.Getenv("CONTINUUM_COMBINE_DUE_DATA")=="1"
	cfg.SnapshotArena=cfg.SnapshotArena||os.Getenv("CONTINUUM_SNAPSHOT_ARENA")=="1"
	epfd, err := unix.EpollCreate1(unix.EPOLL_CLOEXEC)
	if err != nil {
		return nil, fmt.Errorf("reactor %d: epoll_create1: %w", cfg.ID, err)
	}
	wakeFD, err := unix.Eventfd(0, unix.EFD_NONBLOCK|unix.EFD_CLOEXEC)
	if err != nil {
		unix.Close(epfd)
		return nil, fmt.Errorf("reactor %d: eventfd: %w", cfg.ID, err)
	}
	ev := tokenEvent(unix.EPOLLIN, makeToken(tokenKindWake, uint32(cfg.ID), 1))
	if err := unix.EpollCtl(epfd, unix.EPOLL_CTL_ADD, wakeFD, &ev); err != nil {
		unix.Close(wakeFD)
		unix.Close(epfd)
		return nil, fmt.Errorf("reactor %d: register wake: %w", cfg.ID, err)
	}
	r := &Reactor{
		cfg:      cfg,
		trafficArmed: !cfg.DeferTraffic,
		epfd:     epfd,
		wakeFD:   wakeFD,
		stats:    stats,
		cmds:     make(chan command, 2048),
		started:  make(chan struct{}),
		done:     make(chan struct{}),
		sessions: sessionTable{indexed:cfg.IndexedSessions},
		nextGen:  1,
		scratch:  make([]byte, cfg.ScratchSize),
		frameBuf: make([]byte, 0, protocolFrameCap(cfg)+60),
	}
	return r, nil
}

func protocolFrameCap(cfg Config) int { return 28 + cfg.PayloadBytes }

// Start launches the locked reactor thread.
func (r *Reactor) Start() error {
	go func() {
		defer close(r.done)
		release,err:=r.bindThread(os.Getenv("CONTINUUM_REACTOR_THREAD"))
		if err!=nil{
			r.startErr=err
			r.shutdown()
			close(r.started)
			return
		}
		defer release()
		close(r.started)
		r.loop()
	}()
	<-r.started
	return r.startErr
}

// Independent phase slices prevent a timer burst from starving I/O or
// migration commands. A single syscall or command is never interrupted.
const phaseSlice = time.Millisecond

func (r *Reactor) loop() {
	events := make([]unix.EpollEvent, 512)
	eventHead, eventEnd := 0, 0
	defer r.flushHot()
	for {
		r.flushHot()
		r.drainCommands()
		if r.stop.Load() {
			r.shutdown()
			return
		}
		r.runTimersUntil(monoNow(),512,time.Now().Add(phaseSlice))
		r.processReadyUntil(512,time.Now().Add(phaseSlice))
		r.resumeBudgetPaused()
		r.flushHot()

		if eventHead == eventEnd {
			n,err := unix.EpollWait(r.epfd,events,r.computeTimeout())
			if err != nil {
				if err == unix.EINTR {continue}
				r.loopErr.Store(err)
				r.shutdown()
				return
			}
			eventHead,eventEnd=0,n
		}
		// Keep events already removed from the kernel ready list until
		// dispatched. Never issue a blocking wait while such work remains.
		deadline:=time.Now().Add(phaseSlice)
		for count:=0;eventHead<eventEnd && count<128;count++ {
			if count>0 && count%8==0 && !time.Now().Before(deadline) {break}
			r.dispatch(events[eventHead])
			eventHead++
		}
	}
}

func (r *Reactor) computeTimeout() int {
	if len(r.cmds)>0 || r.readyHead < len(r.ready) {
		return 0
	}
	if len(r.budgetPaused) > 0 {
		// Re-check the global budget soon; this is the only wakeup source for
		// a session paused before it read the socket.
		return 1
	}
	if deadline,ok:=r.timerDeadline();ok {
		d := deadline - monoNow()
		if d <= 0 {
			return 0
		}
		ms := int((d + int64(time.Millisecond) - 1) / int64(time.Millisecond))
		if ms > 1000 {
			ms = 1000
		}
		return ms
	}
	return -1
}

func (r *Reactor) wake() {
	var one [8]byte
	one[0] = 1
	_, _ = unix.Write(r.wakeFD, one[:])
}

// pauseForBudget stops reading a session while the global queued-bytes budget
// is exhausted and remembers it, so the reactor can resume it later.
func (r *Reactor) pauseForBudget(s *Session) {
	s.readPaused = true
	if s.budgetPaused {
		return
	}
	s.budgetPaused = true
	r.budgetPaused = append(r.budgetPaused, s.token)
	r.stats.Counters.ReadBudgetPauses.Add(1)
}

// resumeBudgetPaused re-arms sessions paused by the global budget once it has
// recovered to half. It runs in the reactor loop only.
func (r *Reactor) resumeBudgetPaused() {
	if len(r.budgetPaused) == 0 {
		return
	}
	if r.stats.Counters.QueuedBytes.Load() > r.cfg.GlobalQueuedMax/2 {
		return
	}
	n:=min(256,len(r.budgetPaused))
	paused := r.budgetPaused[:n]
	r.budgetPaused = r.budgetPaused[n:]
	if len(r.budgetPaused)==0 {r.budgetPaused=nil}
	for _, tok := range paused {
		s, ok := r.sessions.get(tokenSlot(tok))
		if !ok || s.token != tok || s.closed || s.removed || !s.budgetPaused {
			continue
		}
		s.budgetPaused = false
		s.readPaused = len(s.State.Out) >= r.cfg.OutHigh
		if !s.readPaused { r.enqueueReady(s) }
	}
}

func (r *Reactor) drainCommands() {
	deadline:=time.Now().Add(phaseSlice)
	for n:=0;n<16;n++ {
		if n>0 && !time.Now().Before(deadline) {return}
		select {
		case c := <-r.cmds:
			r.apply(c)
		default:
			return
		}
	}
}

func (r *Reactor) apply(c command) {
	switch c.kind {
	case cmdAddBatch:
		for i := range c.add {
			nc := c.add[i]
			if err := r.addSession(nc); err != nil {
				r.stats.Counters.ProtocolErrors.Add(1)
				_ = closeFD(nc.FD)
			}
		}
	case cmdQuiesce:
		res := r.quiesce(c.n, c.maxSize)
		c.reply <- res
	case cmdAdopt:
		err := r.adoptBatch(c.adopt)
		c.reply <- err
	case cmdRestore:
		err := r.restore(c.adopt)
		c.reply <- err
	case cmdDrain:
		n := 0
		for _, s := range r.sessions.each {
			if s.draining {
				continue
			}
			s.draining = true
			s.State.SetFlag(session.FlagDrain, true)
			r.removeTimer(s)
			s.clearReady()
			r.maybeFinalize(s)
			n++
		}
		c.reply <- n
	case cmdStop:
		r.stop.Store(true)
		close(c.reply)
		r.wake()
	case cmdBarrier:
		c.reply <- r.active.Load()
	case cmdArmTraffic:
		r.armTraffic()
		close(c.reply)
	case cmdSocketMemory:
		c.reply <- r.sampleSocketMemory(c.n)
	case cmdView:
		c.reply <- View{ID: r.cfg.ID, Active: r.active.Load(), Ready: len(r.ready) - r.readyHead, Timers: r.timerCount()}
	}
}

func (r *Reactor) dispatch(ev unix.EpollEvent) {
	switch tokenKind(eventToken(ev)) {
	case tokenKindWake:
		var buf [8]byte
		for {
			if _, err := unix.Read(r.wakeFD, buf[:]); err != nil {
				break
			}
		}
		return
	case tokenKindSession:
		slot := tokenSlot(eventToken(ev))
		s, ok := r.sessions.get(slot)
		if !ok || s.token != eventToken(ev) {
			return // stale event from a previous registration
		}
		if s.removed || s.closed {
			return
		}
		if ev.Events&(unix.EPOLLERR|unix.EPOLLHUP) != 0 && ev.Events&unix.EPOLLIN == 0 {
			// Attempt to drain a final chunk first; read errors report the
			// real failure and avoid treating a half-close as a reset.
			r.readSession(s)
			if !s.closed && ev.Events&unix.EPOLLOUT != 0 {
				s.writeBlocked = false
				r.writeSession(s)
			}
			if !s.closed {
				r.closeSession(s, "epoll hup/error")
			}
			return
		}
		if ev.Events&unix.EPOLLOUT != 0 {
			s.writeBlocked = false
			r.writeSession(s)
			if s.closed {
				return
			}
		}
		if ev.Events&(unix.EPOLLIN|unix.EPOLLRDHUP) != 0 {
			// A short read exhausts a stream socket's current read space.
			// Still read through EOF when a hangup/error was reported.
			short := r.cfg.ShortRead && ev.Events&(unix.EPOLLRDHUP|unix.EPOLLHUP|unix.EPOLLERR)==0
			r.readSessionReady(s,short)
			if s.closed {
				return
			}
		}
	}
}

func (r *Reactor) shutdown() {
	for _, s := range r.sessions.each {
		r.closeSession(s, "reactor shutdown")
	}
	unix.Close(r.wakeFD)
	unix.Close(r.epfd)
}

func (r *Reactor) runTimers(now int64, budget int) {
	r.runTimersUntil(now,budget,time.Time{})
}

func (r *Reactor) runTimersUntil(now int64,budget int,deadline time.Time) {
	for count:=0;count<budget;count++ {
		if count>0 && count%8==0 && !deadline.IsZero() {
			if !time.Now().Before(deadline) {return}
			now=monoNow()
		}
		s:=r.dueTimer(now)
		if s==nil{return}
		if s.closed || s.removed || s.draining || s.State.Drain() || s.State.PeerClosed() || !s.State.Welcomed() {
			r.removeTimer(s)
			continue
		}
		// Keep the root installed. A periodic timer only moves forward,
		// so generateData fixes its index once instead of pop+push.
		r.generateData(s, now)
	}
}

func (r *Reactor) processReady(budget int) {
	r.processReadyUntil(budget,time.Time{})
}

func (r *Reactor) processReadyUntil(budget int,deadline time.Time) {
	for count:=0;count<budget && r.readyHead<len(r.ready);count++ {
		if count>0 && count%8==0 && !deadline.IsZero() && !time.Now().Before(deadline) {break}
		tok := r.ready[r.readyHead]
		r.ready[r.readyHead] = 0
		r.readyHead++
		slot := tokenSlot(tok)
		s, ok := r.sessions.get(slot)
		if !ok || s.token != tok || s.closed || s.removed {
			continue
		}
		if !s.queued {continue}
		read:=s.readyRead
		s.clearReady()
		r.serviceReady(s,read)
	}
	if r.readyHead == len(r.ready) {
		r.ready = r.ready[:0]
		r.readyHead = 0
	} else if r.readyHead > 1024 && r.readyHead*2 > len(r.ready) {
		copy(r.ready, r.ready[r.readyHead:])
		r.ready = r.ready[:len(r.ready)-r.readyHead]
		r.readyHead = 0
	}
}

// Read work is explicit: a write-only requeue does not require a speculative
// read syscall. Initial adoption and read-budget recovery still request a
// conservative drain, regardless of kernel readiness.
func (r *Reactor) enqueueReady(s *Session) {
	if s.closed||s.removed{return}
	s.readyRead=true
	r.enqueueWrite(s)
}
func (r *Reactor) enqueueWrite(s *Session){
	if s.queued||s.closed||s.removed{return}
	s.queued=true
	r.ready=append(r.ready,s.token)
}

// service performs one bounded unit of read and write work. The caller owns
// dispatch; this method never blocks on IPC.
func (r *Reactor) service(s *Session) { r.serviceReady(s,true) }
func (r *Reactor) serviceReady(s *Session, read bool) {
	if s.State.Out != nil {
		r.writeSession(s)
		if s.closed {
			return
		}
	}
	if read {
		r.readSession(s)
		if s.closed{return}
	}
	if s.State.PendingAck() {
		r.flushAck(s)
	}
	if s.State.Out != nil {
		r.writeSession(s)
	}
	r.maybeSendMigrated(s)
	r.maybeFinalize(s)
}

func (r *Reactor) readSession(s *Session) {
	// Local requeues and ownership restoration use conservative draining.
	r.readSessionReady(s,false)
}

func (r *Reactor) readSessionReady(s *Session, allowShort bool) {
	if s.closed || s.removed || s.readPaused {
		return
	}
	if r.stats.Counters.QueuedBytes.Load() > r.cfg.GlobalQueuedMax {
		// Global memory pressure: leave unread data in the kernel. TCP
		// backpressure propagates to the sender. Edge-triggered epoll will not
		// report those buffered bytes again, so the reactor must resume this
		// session when the budget recovers.
		r.pauseForBudget(s)
		return
	}
	budget := r.cfg.ReadBudget
	frames := 0
	for budget > 0 && frames < r.cfg.MaxFrames {
		n, err := unix.Read(s.fd, r.scratch)
		if n > 0 {
			s.lastRecvAt = monoNow()
			r.addBytesIn(int64(n))
			budget -= n
			frames += 1 + n/128
			if e := r.consume(s, r.scratch[:n]); e != nil {
				r.protocolClose(s, e)
				return
			}
			if s.closed || s.removed {
				return
			}
			if s.State.Out != nil && len(s.State.Out) >= r.cfg.OutHigh {
				s.readPaused = true
				break
			}
			if allowShort && err==nil && n<len(r.scratch) {break}
			continue
		}
		if n == 0 && err == nil {
			r.peerEOF(s)
			return
		}
		if err == unix.EAGAIN || err == unix.EWOULDBLOCK {
			break
		}
		if err == unix.EINTR {
			continue
		}
		r.closeSession(s, fmt.Sprintf("read: %v", err))
		return
	}
	if budget <= 0 || frames >= r.cfg.MaxFrames {
		r.stats.Counters.Requeues.Add(1)
		r.enqueueReady(s)
	}
	if !s.closed && !s.removed && s.State.PendingAck() {
		r.flushAck(s)
	}
}

func (r *Reactor) writeSession(s *Session) {
	if s.closed || s.removed || s.State.Out == nil || s.writeBlocked {
		return
	}
	budget := r.cfg.WriteBudget
	for len(s.State.Out) > 0 && budget > 0 {
		n, err := unix.Write(s.fd, s.State.Out)
		if n > 0 {
			budget -= n
			r.addBytesOut(int64(n))
			r.stats.Counters.QueuedBytes.Add(-int64(n))
			s.State.Out = s.State.Out[n:]
		}
		if err != nil {
			if err == unix.EAGAIN || err == unix.EWOULDBLOCK {
				s.writeBlocked = true
				if err := r.watchWrite(s, true); err != nil {
					r.closeSession(s, fmt.Sprintf("epoll write interest: %v", err))
					return
				}
				break
			}
			if err == unix.EINTR {
				continue
			}
			r.closeSession(s, fmt.Sprintf("write: %v", err))
			return
		}
	}
	if len(s.State.Out) == 0 {
		s.State.Out = nil
		s.writeBlocked = false
		if err := r.watchWrite(s, false); err != nil {
			r.closeSession(s, fmt.Sprintf("epoll write interest: %v", err))
			return
		}
		if s.readPaused && !s.budgetPaused {
			s.readPaused = false
			r.enqueueReady(s)
		}
		s.clearMigratedNeed()
		r.maybeSendMigrated(s)
		r.maybeFinalize(s)
		return
	}
	if budget <= 0 {
		r.stats.Counters.Requeues.Add(1)
		r.enqueueWrite(s)
	}
}

func (r *Reactor) addSession(nc NewConn) error {
	if nc.FD < 0 {
		return errors.New("negative fd")
	}
	slot, gen, tok, err := r.allocSlot()
	if err != nil { return err }
	s := &Session{
		State:      session.New(nc.SessionID, uint64(r.cfg.IntervalNanos), uint32(r.cfg.PayloadBytes)),
		fd:         nc.FD,
		slot:       slot,
		gen:        gen,
		token:      tok,
		timerIndex: -1,
	}
	s.State.ClientID = nc.ClientID
	cookie, err := unix.GetsockoptUint64(nc.FD, unix.SOL_SOCKET, soCookie)
	if err == nil {
		s.cookie = cookie
	}
	if err := r.addEpoll(s); err != nil {
		// cmdAddBatch owns the descriptor until successful installation.
		r.freeSlot(slot)
		return err
	}
	r.sessions.put(slot,s)
	r.active.Add(1)
	r.stats.Counters.Accepted.Add(1)
	r.stats.Counters.Active.Add(1)
	r.enqueueReady(s)
	return nil
}

func (r *Reactor) allocSlot() (uint32, uint64, uint64, error) {
	if r.nextGen == 0 { r.nextGen = 1 }
	if r.nextGen > genMask {
		return 0, 0, 0, errors.New("reactor: token generation exhausted")
	}
	var slot uint32
	if n := len(r.freeSlots); n > 0 {
		slot = r.freeSlots[n-1]
		r.freeSlots = r.freeSlots[:n-1]
	} else {
		if r.nextSlot >= maxSlots {
			return 0, 0, 0, errors.New("reactor: slot space exhausted")
		}
		slot = r.nextSlot
		r.nextSlot++
	}
	gen := r.nextGen
	r.nextGen++
	return slot, gen, makeToken(tokenKindSession, slot, gen), nil
}

func (r *Reactor) freeSlot(slot uint32) { r.freeSlots = append(r.freeSlots, slot) }

func (r *Reactor) addEpoll(s *Session) error {
	events := uint32(epollEvents)
	if r.cfg.DynamicWriteInterest { events &^= unix.EPOLLOUT }
	ev := tokenEvent(events, s.token)
	return unix.EpollCtl(r.epfd, unix.EPOLL_CTL_ADD, s.fd, &ev)
}

// Only actual kernel backpressure arms writable readiness. Queued user-space
// output is independently runnable, including newly adopted output.
func (r *Reactor) watchWrite(s *Session, on bool) error {
	if !r.cfg.DynamicWriteInterest || s.writeWatched == on { return nil }
	events := uint32(epollEvents)
	if !on { events &^= unix.EPOLLOUT }
	ev := tokenEvent(events, s.token)
	if err := unix.EpollCtl(r.epfd, unix.EPOLL_CTL_MOD, s.fd, &ev); err != nil { return err }
	s.writeWatched = on
	return nil
}

// closeKind maps the internal close reason prefixes to a counted category. The
// reasons are literals in this package, so the prefix is stable.
func closeKind(reason string) string {
	switch {
	case strings.HasPrefix(reason, "protocol:"):
		return "protocol"
	case strings.HasPrefix(reason, "read:"):
		return "read_error"
	case strings.HasPrefix(reason, "write:"):
		return "write_error"
	case strings.HasPrefix(reason, "write frame:"):
		return "write_error"
	case strings.HasPrefix(reason, "epoll"):
		return "epoll"
	case reason == "peer half-closed and flushed":
		return "peer_eof"
	case reason == "drained":
		return "drain"
	case strings.Contains(reason, "shutdown"):
		return "shutdown"
	case strings.Contains(reason, "adoption"):
		return "adopt"
	default:
		return "other"
	}
}

func (r *Reactor) closeSession(s *Session, reason string) {
	if s.closed {
		return
	}
	s.closed = true
	s.budgetPaused = false
	r.stats.Counters.CountClose(closeKind(reason))
	if current, ok := r.sessions.get(s.slot); ok && current==s {
		r.sessions.remove(s.slot)
		_ = unix.EpollCtl(r.epfd, unix.EPOLL_CTL_DEL, s.fd, nil)
		r.active.Add(-1)
		r.stats.Counters.Active.Add(-1)
		r.stats.Counters.Closed.Add(1)
		r.freeSlot(s.slot)
	}
	r.removeTimer(s)
	if s.State.Out != nil {
		r.stats.Counters.QueuedBytes.Add(-int64(len(s.State.Out)))
		s.State.Out = nil
	}
	s.queued = false
	if s.fd >= 0 {
		_ = closeFD(s.fd)
		s.fd = -1
	}
}

func (r *Reactor) protocolClose(s *Session, err error) {
	r.stats.Counters.ProtocolErrors.Add(1)
	if err == protocolErrDigest {
		r.stats.Counters.DigestErrors.Add(1)
	}
	r.closeSession(s, err.Error())
}

// Public operations.

func (r *Reactor) AddBatch(conns []NewConn) {
	// The acceptor reuses its per-reactor slice after this call. Take a copy so
	// a queued command cannot observe fds from a later accept batch.
	owned := make([]NewConn, len(conns))
	copy(owned, conns)
	c := command{kind: cmdAddBatch, add: owned}
	select {
	case r.cmds <- c:
	default:
		// The channel is bounded so a stalled reactor applies accept
		// backpressure instead of unbounded memory growth.
		r.cmds <- c
	}
	r.wake()
}

// A stopped reactor must not strand a migration worker. If it completed
// the command immediately before shutdown, prefer the ownership reply.
func (r *Reactor) ownershipCommand(c command)(any,error){
	c.reply=make(chan any,1)
	select{
	case <-r.done:return nil,errors.New("reactor stopped")
	default:
	}
	select{
	case r.cmds<-c:
	case <-r.done:return nil,errors.New("reactor stopped")
	}
	r.wake()
	select{
	case v:=<-c.reply:return v,nil
	case <-r.done:
		select{case v:=<-c.reply:return v,nil;default:return nil,errors.New("reactor stopped before ownership command")}
	}
}

func (r *Reactor) Quiesce(n,maxBytes int)([]Prepared,int,error){
	v,err:=r.ownershipCommand(command{kind:cmdQuiesce,n:n,maxSize:maxBytes})
	if err!=nil{return nil,0,err}
	res:=v.(quiesceResult)
	return res.prepared,res.active,res.err
}
func (r *Reactor) Adopt(batch []Adopted)error{
	v,err:=r.ownershipCommand(command{kind:cmdAdopt,adopt:batch})
	if err!=nil{return err}
	if v==nil{return nil}
	return v.(error)
}
func (r *Reactor) Restore(batch []Adopted)error{
	v,err:=r.ownershipCommand(command{kind:cmdRestore,adopt:batch})
	if err!=nil{return err}
	if v==nil{return nil}
	return v.(error)
}

func (r *Reactor) Drain() int {
	reply := make(chan any, 1)
	r.cmds <- command{kind: cmdDrain, reply: reply}
	r.wake()
	return (<-reply).(int)
}

// Barrier orders all commands already enqueued for this reactor. It is used
// after listener detach to make sure no accepted fd is still in flight.
func (r *Reactor) Barrier() int64 {
	reply := make(chan any, 1)
	r.cmds <- command{kind: cmdBarrier, reply: reply}
	r.wake()
	return (<-reply).(int64)
}

func (r *Reactor) View() View {
	reply := make(chan any, 1)
	r.cmds <- command{kind: cmdView, reply: reply}
	r.wake()
	return (<-reply).(View)
}

func (r *Reactor) Active() int64 { return r.active.Load() }

// ID returns the reactor index chosen at construction.
func (r *Reactor) ID() int { return r.cfg.ID }

func (r *Reactor) Stop() error {
	reply := make(chan any, 1)
	r.cmds <- command{kind: cmdStop, reply: reply}
	r.wake()
	<-reply
	<-r.done
	if e, ok := r.loopErr.Load().(error); ok && e != nil {
		return e
	}
	return nil
}

func closeFD(fd int) error {
	if fd < 0 {
		return nil
	}
	return unix.Close(fd)
}

// monoNow returns CLOCK_MONOTONIC nanoseconds. Every process on the host
// shares this clock, so a snapshot's NextSendAt remains meaningful after a
// process handoff.
func monoNow() int64 { return monotime.Now() }

func (r *Reactor) armTraffic() {
	if r.trafficArmed { return }
	r.trafficArmed = true
	now := monoNow()
	for _, s := range r.sessions.each {
		if !s.closed && !s.removed && !s.draining && s.State.Welcomed() && !s.State.PeerClosed() {
			s.State.NextSendAt = alignSlot(now, timerPhase(s.SessionID, s.State.IntervalNanos), s.State.IntervalNanos)
			r.updateTimer(s)
		}
	}
}

// ArmTraffic executes on the owning reactor; no external goroutine touches
// its timer heap. Idempotent and only used before an upgrade can begin.
func (r *Reactor) ArmTraffic() error {
	reply := make(chan any, 1)
	select {
	case r.cmds <- command{kind:cmdArmTraffic,reply:reply}:
	case <-r.done: return errors.New("reactor stopped before arm")
	}
	r.wake()
	select {
	case <-reply: return nil
	case <-r.done: return errors.New("reactor stopped during arm")
	}
}
