// Linux-only independent load generator. One event loop per process, no
// per-connection goroutines or timers. Connection establishment uses bounded
// Go dial workers, after which the original kernel socket is adopted here.
package loadgen

import (
	"encoding/binary"
	"errors"
	"fmt"
	cp "github.com/aasheesh/continuum/internal/clientproto"
	"github.com/aasheesh/continuum/internal/protocol"
	"golang.org/x/sys/unix"
	"net"
	"net/netip"
	"os"
	"sync/atomic"
	"time"
	"unsafe"
)

const epQueueLimit = 64 << 10
const epGlobalQueueLimit = 128 << 20

// loopTrace is diagnostic-only instrumentation enabled with
// CONTINUUM_LOADGEN_TRACE=1. It counts what the single event loop actually did
// and how much wall time each phase consumed; it is nil in canonical runs.
type loopTrace struct {
	Iterations     atomic.Int64
	Timers         atomic.Int64
	Events         atomic.Int64
	ReadyRead      atomic.Int64
	ReadyWrite     atomic.Int64
	EpollCalls     atomic.Int64
	EpollZero      atomic.Int64
	EpollEvents    atomic.Int64
	EpollTimeoutMs atomic.Int64
	ReadSyscalls   atomic.Int64
	ReadData       atomic.Int64
	ReadShort      atomic.Int64
	ReadBytes      atomic.Int64
	ReadFrames     atomic.Int64
	WriteSyscalls  atomic.Int64
	WriteBytes     atomic.Int64
	WriteEAGAIN    atomic.Int64
	WriteQueued    atomic.Int64
	IterationNs    atomic.Int64
	TimerNs        atomic.Int64
	ReadyNs        atomic.Int64
	WaitNs         atomic.Int64
	EventNs        atomic.Int64
	MaxReadyRead   atomic.Int64
	MaxReadyWrite  atomic.Int64
	MaxQueued      atomic.Int64
	MaxPendingData atomic.Int64
}

func atomicMax(a *atomic.Int64, v int64) {
	for {
		m := a.Load()
		if v <= m || a.CompareAndSwap(m, v) {
			return
		}
	}
}
func (t *loopTrace) snapshot() map[string]int64 {
	return map[string]int64{
		"iterations": t.Iterations.Load(), "timers": t.Timers.Load(), "events": t.Events.Load(),
		"ready_read": t.ReadyRead.Load(), "ready_write": t.ReadyWrite.Load(),
		"epoll_calls": t.EpollCalls.Load(), "epoll_zero": t.EpollZero.Load(), "epoll_events": t.EpollEvents.Load(),
		"epoll_timeout_ms": t.EpollTimeoutMs.Load(),
		"read_syscalls":    t.ReadSyscalls.Load(), "read_data": t.ReadData.Load(), "read_short": t.ReadShort.Load(),
		"read_bytes": t.ReadBytes.Load(), "read_frames": t.ReadFrames.Load(),
		"write_syscalls": t.WriteSyscalls.Load(), "write_bytes": t.WriteBytes.Load(),
		"write_eagain": t.WriteEAGAIN.Load(), "write_queued": t.WriteQueued.Load(),
		"iteration_ns": t.IterationNs.Load(), "timer_ns": t.TimerNs.Load(), "ready_ns": t.ReadyNs.Load(),
		"wait_ns": t.WaitNs.Load(), "event_ns": t.EventNs.Load(),
		"max_ready_read": t.MaxReadyRead.Load(), "max_ready_write": t.MaxReadyWrite.Load(),
		"max_queued": t.MaxQueued.Load(), "max_pending_data": t.MaxPendingData.Load(),
	}
}

type epClient struct {
	c                                            *client
	owner                                        *epLoop
	fd                                           int
	timerIndex                                   int
	bucket                                       *verifierBucket
	prev, nextTimer                              *epClient
	next                                         int64
	out, partial                                 []byte
	blocked, readQueued, writeQueued, endPending bool
	writeWatched                                 bool
	writeFinished, peerFIN                       bool
	token                                        int32
	dataRemaining                                int // bytes through the end of the active DATA, including a coalesced ACK prefix
	dataStarted                                  int64
	batchingAck                                  bool
	pendingAck                                   []byte
	deferring                                    bool
}

type epLoop struct {
	d                        *driver
	clients                  []*client
	epfd                     int
	timers                   epTimers
	buckets                  verifierBuckets
	bucketTimers             bool
	readReady, writeReady    []*epClient
	queued                   int
	pendingData              int
	shortRead                bool
	dynamicOut               bool
	scratch                  []byte
	payload, frame, ackFrame []byte
	ackBatch, combineBuf     []byte
	ackPayload               [32]byte
	stopping                 bool
	lateCoalesce             bool
	lateCoalesceBudget       int
	tr                       *loopTrace
}

type epTimers []*epClient

func (h epTimers) Len() int           { return len(h) }
func (h epTimers) Less(i, j int) bool { return h[i].next < h[j].next }
func (h epTimers) Swap(i, j int)      { h[i], h[j] = h[j], h[i]; h[i].timerIndex = i; h[j].timerIndex = j }
func (h *epTimers) Push(x any)        { e := x.(*epClient); e.timerIndex = len(*h); *h = append(*h, e) }
func (h *epTimers) Pop() any {
	a := *h
	n := len(a) - 1
	e := a[n]
	a[n] = nil
	*h = a[:n]
	e.timerIndex = -1
	return e
}

func takeTCPFD(conn net.Conn) (int, error) {
	tc, ok := conn.(*net.TCPConn)
	if !ok {
		return -1, errors.New("epoll: expected TCP")
	}
	// The Go socket is already nonblocking. Duplicate its descriptor
	// directly under RawConn's lifetime guard, instead of File() creating
	// a temporary descriptor and changing its blocking mode.
	raw, err := tc.SyscallConn()
	if err != nil {
		return -1, err
	}
	fd := -1
	var dupErr error
	if err = raw.Control(func(original uintptr) { fd, dupErr = unix.FcntlInt(original, unix.F_DUPFD_CLOEXEC, 0) }); err != nil {
		if fd >= 0 {
			unix.Close(fd)
		}
		return -1, err
	}
	if dupErr != nil {
		return -1, dupErr
	}
	flags, err := unix.FcntlInt(uintptr(fd), unix.F_GETFL, 0)
	if err != nil || flags&unix.O_NONBLOCK == 0 {
		unix.Close(fd)
		return -1, fmt.Errorf("adopted TCP descriptor is not nonblocking: %v", err)
	}
	if err = conn.Close(); err != nil {
		unix.Close(fd)
		return -1, err
	}
	return fd, nil
}

// Re-read the numeric endpoint on every identity check. Using caller-owned
// sockaddr storage avoids the heap objects allocated by unix.Getsockname and
// unix.Getpeername. Both syscalls take a socklen_t* and return network-order
// ports. Unknown families, lengths and unresolved zones fail closed.
func socketEndpoint(fd int, peer bool) netip.AddrPort {
	op := uintptr(unix.SYS_GETSOCKNAME)
	if peer {
		op = unix.SYS_GETPEERNAME
	}
	var raw unix.RawSockaddrAny
	size := uint32(unsafe.Sizeof(raw))
	_, _, errno := unix.Syscall(op, uintptr(fd), uintptr(unsafe.Pointer(&raw)), uintptr(unsafe.Pointer(&size)))
	if errno != 0 {
		return netip.AddrPort{}
	}
	switch raw.Addr.Family {
	case unix.AF_INET:
		if size != unix.SizeofSockaddrInet4 {
			return netip.AddrPort{}
		}
		a := (*unix.RawSockaddrInet4)(unsafe.Pointer(&raw))
		port := binary.BigEndian.Uint16((*[2]byte)(unsafe.Pointer(&a.Port))[:])
		return netip.AddrPortFrom(netip.AddrFrom4(a.Addr), port)
	case unix.AF_INET6:
		if size != unix.SizeofSockaddrInet6 {
			return netip.AddrPort{}
		}
		a := (*unix.RawSockaddrInet6)(unsafe.Pointer(&raw))
		ip := netip.AddrFrom16(a.Addr).Unmap()
		if a.Scope_id != 0 {
			i, err := net.InterfaceByIndex(int(a.Scope_id))
			if err != nil || !ip.Is6() {
				return netip.AddrPort{}
			}
			ip = ip.WithZone(i.Name)
		}
		port := binary.BigEndian.Uint16((*[2]byte)(unsafe.Pointer(&a.Port))[:])
		return netip.AddrPortFrom(ip, port)
	}
	return netip.AddrPort{}
}

func (e *epClient) sameIdentity() bool {
	cookie, err := unix.GetsockoptUint64(e.fd, unix.SOL_SOCKET, 57)
	if err != nil || cookie != e.c.clientCookie {
		return false
	}
	return e.c.localAddr.IsValid() && e.c.remoteAddr.IsValid() &&
		socketEndpoint(e.fd, false) == e.c.localAddr && socketEndpoint(e.fd, true) == e.c.remoteAddr
}
func (e *epClient) close() {
	if e.fd < 0 {
		return
	}
	if l := e.owner; l != nil {
		_ = unix.EpollCtl(l.epfd, unix.EPOLL_CTL_DEL, e.fd, nil)
		l.removeTimer(e)
		l.queued -= len(e.out)
		if e.dataRemaining > 0 {
			l.pendingData--
		}
	}
	_ = unix.Close(e.fd)
	e.fd = -1
	e.out = nil
	e.partial = nil
	e.dataRemaining = 0
}

// Advance a DATA record only when the complete frame was accepted by TCP.
// When ACKs precede DATA in the same write, short writes may contain only
// ACK bytes. Account through the end of DATA, not just for its length.
func (e *epClient) written(n int) {
	if e.dataRemaining == 0 {
		return
	}
	e.dataRemaining -= min(n, e.dataRemaining)
	if e.dataRemaining != 0 {
		return
	}
	c := e.c
	now := monoNow()
	c.inflight[len(c.inflight)-1].sent = now
	c.recordWindowSend(c.inflight[len(c.inflight)-1].intended, now)
	c.sent++
	c.nextSend++
	c.m.ClientSent.Add(1)
	c.m.WriteLatency.Observe(now - e.dataStarted)
	e.owner.pendingData--
}

// With one writer per verifier loop, only unflushed bytes need to be private
// to the socket. send copies any unwritten tail into e.out before returning.
// The returned slice must be consumed before preparing the next loop write.
func (e *epClient) prependAck(frame []byte) []byte {
	if len(e.pendingAck) == 0 {
		return frame
	}
	l := e.owner
	n := len(e.pendingAck) + len(frame)
	if cap(l.combineBuf) < n {
		l.combineBuf = make([]byte, 0, n)
	}
	l.combineBuf = append(append(l.combineBuf[:0], e.pendingAck...), frame...)
	e.pendingAck = e.pendingAck[:0]
	return l.combineBuf
}

func (e *epClient) prepareDataWrite(frame []byte) []byte {
	wire := e.prependAck(frame)
	e.dataRemaining = len(wire)
	return wire
}
func (e *epClient) appendOut(b []byte) error {
	l := e.owner
	if len(e.out)+len(b) > epQueueLimit || l.queued+len(b) > epGlobalQueueLimit {
		return errors.New("epoll verifier output budget exceeded")
	}
	e.out = append(e.out, b...)
	l.queued += len(b)
	return nil
}
func (e *epClient) watchWrite(on bool) error {
	if !e.owner.dynamicOut || e.writeWatched == on {
		return nil
	}
	events := uint32(unix.EPOLLIN | unix.EPOLLOUT | unix.EPOLLRDHUP | unix.EPOLLET)
	if !on {
		events &^= unix.EPOLLOUT
	}
	ev := unix.EpollEvent{Events: events, Fd: e.token}
	if err := unix.EpollCtl(e.owner.epfd, unix.EPOLL_CTL_MOD, e.fd, &ev); err != nil {
		return err
	}
	e.writeWatched = on
	return nil
}

// stageAck stages a DATA acknowledgement while the read chunk is being parsed.
func (e *epClient) stageAck(b []byte, now int64) bool {
	// Once an ACK in this chunk is due immediately, no later ACK can
	// join pendingAck: that buffer goes on the wire before ackBatch.
	if (!e.batchingAck || len(e.owner.ackBatch) == 0) && e.canDeferAck(now) {
		e.pendingAck = append(e.pendingAck, b...)
		return true
	}
	if e.batchingAck {
		e.owner.ackBatch = append(e.owner.ackBatch, b...)
		return true
	}
	return false
}
func (e *epClient) send(b []byte) error {
	if e.fd < 0 {
		return errors.New("epoll verifier closed")
	}
	if e.deferring && e.stageAck(b, monoNow()) {
		return nil
	}
	if e.batchingAck {
		e.owner.ackBatch = append(e.owner.ackBatch, b...)
		return nil
	}
	if len(e.out) > 0 {
		return e.appendOut(b)
	}
	for len(b) > 0 {
		if e.owner.tr != nil {
			e.owner.tr.WriteSyscalls.Add(1)
		}
		n, err := unix.Write(e.fd, b)
		if n > 0 {
			if e.owner.tr != nil {
				e.owner.tr.WriteBytes.Add(int64(n))
			}
			e.written(n)
			b = b[n:]
		}
		if err == unix.EINTR {
			continue
		}
		if err == unix.EAGAIN {
			if e.owner.tr != nil {
				e.owner.tr.WriteEAGAIN.Add(1)
			}
			e.blocked = true
			if err := e.watchWrite(true); err != nil {
				return err
			}
			return e.appendOut(b)
		}
		if err != nil {
			return err
		}
		if n == 0 {
			return errors.New("epoll write made no progress")
		}
	}
	return nil
}
func (e *epClient) flush() error {
	if e.blocked || e.fd < 0 {
		return nil
	}
	for i := 0; i < 16 && len(e.out) > 0; i++ {
		if e.owner.tr != nil {
			e.owner.tr.WriteSyscalls.Add(1)
		}
		n, err := unix.Write(e.fd, e.out)
		if n > 0 {
			if e.owner.tr != nil {
				e.owner.tr.WriteBytes.Add(int64(n))
			}
			e.written(n)
			e.out = e.out[n:]
			e.owner.queued -= n
		}
		if err == unix.EINTR {
			continue
		}
		if err == unix.EAGAIN {
			if e.owner.tr != nil {
				e.owner.tr.WriteEAGAIN.Add(1)
			}
			e.blocked = true
			return e.watchWrite(true)
		}
		if err != nil {
			return err
		}
		if n == 0 {
			return errors.New("epoll flush made no progress")
		}
	}
	if len(e.out) == 0 {
		e.out = nil
		if err := e.watchWrite(false); err != nil {
			return err
		}
		if e.endPending {
			return e.finishWrite()
		}
	} else if !e.writeQueued {
		e.writeQueued = true
		e.owner.writeReady = append(e.owner.writeReady, e)
	}
	return nil
}

// Do not close until all queued ACKs have entered TCP and peer FIN arrived.
func (e *epClient) finishWrite() error {
	if !e.endPending || len(e.out) > 0 || e.batchingAck {
		return nil
	}
	if err := e.flushPendingAck(); err != nil {
		return err
	}
	if len(e.out) > 0 {
		return nil
	}
	if !e.writeFinished {
		if err := unix.Shutdown(e.fd, unix.SHUT_WR); err != nil {
			return fmt.Errorf("verifier half-close: %w", err)
		}
		e.writeFinished = true
	}
	if e.peerFIN {
		e.c.finish(nil, true)
	}
	return nil
}

const ackDeferWindow = int64(15 * 1000 * 1000)

// canDeferAck holds a verifier ACK for a few milliseconds until this
// connection's own DATA slot fires, so the ACK and DATA leave in one write.
// The wait never exceeds ackDeferWindow and is skipped while draining or when
// the socket already has queued output.
func (e *epClient) canDeferAck(now int64) bool {
	if e.owner == nil || e.owner.stopping || e.endPending || e.blocked || len(e.out) > 0 {
		return false
	}
	d := e.next - now
	return d > 0 && d <= ackDeferWindow
}

// A late timer has already earned its DATA slot. Coalesce without waiting
// another turn, but never do so when the normal generator would skip DATA.
// The loop budgets this extra work separately from its normal timer phase.
func (e *epClient) canCoalesceOverdue(now int64) bool {
	l := e.owner
	return l.lateCoalesceBudget > 0 && !l.stopping && !e.endPending &&
		e.next > 0 && e.next <= now && !e.blocked && len(e.out) == 0 &&
		e.dataRemaining == 0 && len(e.c.inflight) < 64
}

func (e *epClient) flushPendingAck() error {
	if len(e.pendingAck) == 0 || e.fd < 0 {
		return nil
	}
	b := e.pendingAck
	e.pendingAck = e.pendingAck[:0]
	saved := e.deferring
	e.deferring = false
	err := e.send(b)
	e.deferring = saved
	return err
}

func (e *epClient) generate(now int64) {
	c := e.c
	interval := int64(c.interval)
	next := e.next + interval
	missed := int64(0)
	if next <= now {
		missed = (now-next)/interval + 1
		next += missed * interval
	}
	if len(e.out) > 0 || len(c.inflight) >= 64 {
		c.m.MissedSchedules.Add(missed + 1)
		if err := e.flushPendingAck(); err != nil {
			c.m.WriteErrors.Add(1)
			c.fail(err)
			return
		}
	} else {
		c.m.MissedSchedules.Add(missed)
		c.m.ScheduleLag.Observe(now - e.next)
		l := e.owner
		// Fuse deterministic payload generation, rolling digest and CRC32C
		// into one pass, matching the server's DATA fast path.
		frame, digest, ok := cp.AppendDataFrame(l.frame[:0], c.session, c.nextSend, cp.DirClientToServer, c.payload, c.sentDigest)
		if !ok {
			c.m.WriteErrors.Add(1)
			c.fail(errors.New("epoll verifier: invalid DATA payload size"))
			return
		}
		l.frame = frame[:0]
		c.sentDigest = digest
		c.inflight = append(c.inflight, ackRecord{seq: c.nextSend, digest: c.sentDigest, intended: e.next})
		e.dataStarted = monoNow()
		l.pendingData++
		if err := e.send(e.prepareDataWrite(frame)); err != nil {
			c.m.WriteErrors.Add(1)
			c.fail(err)
			return
		}
	}
	e.next = next
	if e.fd >= 0 {
		e.owner.updateTimer(e)
	}
}

func (e *epClient) deliver(h cp.Header, p []byte) bool {
	l, c := e.owner, e.c
	if l.tr != nil {
		l.tr.ReadFrames.Add(1)
	}
	// Scratch ACK storage is owned by this loop; send copies only an
	// unwritten tail, so no client retains the shared buffer.
	c.ackPayload = l.ackPayload[:]
	c.ackFrame = l.ackFrame[:0]
	e.deferring = h.Type == cp.TypeData
	ok := c.handleFrame(h, p, monoNow())
	e.deferring = false
	c.ackPayload = nil
	c.ackFrame = nil
	return ok
}

// consume parses every frame in one read chunk. ACK frames produced while
// parsing the same chunk are coalesced into a single write: a verifier that
// has fallen behind reads several frames at once, and per-frame writes would
// turn that backlog into proportional syscall amplification.
func (e *epClient) consume(b []byte) error {
	l := e.owner
	l.ackBatch = l.ackBatch[:0]
	e.batchingAck = true
	err := e.consumeFrames(b)
	e.batchingAck = false
	if batch := l.ackBatch; len(batch) > 0 {
		l.ackBatch = batch[:0]
		if e.fd >= 0 {
			if err == nil && l.lateCoalesceBudget > 0 {
				now := monoNow()
				if e.canCoalesceOverdue(now) {
					l.lateCoalesceBudget--
					e.pendingAck = append(e.pendingAck, batch...)
					e.generate(now)
					return nil
				}
			}
			werr := e.send(e.prependAck(batch))
			if werr != nil && err == nil {
				err = werr
			}
		}
	}
	// A FIN must never overtake ACKs that were buffered for this read chunk.
	if e.endPending && e.fd >= 0 {
		if ferr := e.finishWrite(); ferr != nil && err == nil {
			err = ferr
		}
	}
	return err
}

func (e *epClient) consumeFrames(b []byte) error {
	for len(b) > 0 || len(e.partial) > 0 {
		if len(e.partial) > 0 {
			if len(e.partial) < cp.HeaderSize {
				n := min(cp.HeaderSize-len(e.partial), len(b))
				e.partial = append(e.partial, b[:n]...)
				b = b[n:]
				if len(e.partial) < cp.HeaderSize {
					return nil
				}
			}
			n, err := cp.StreamFrameSize(e.partial)
			if err != nil {
				return err
			}
			need := n - len(e.partial)
			if need < 0 {
				return cp.ErrLength
			}
			take := min(need, len(b))
			e.partial = append(e.partial, b[:take]...)
			b = b[take:]
			if take < need {
				return nil
			}
			h, p, _, err := cp.ParseStreamFrame(e.partial)
			if err != nil {
				return err
			}
			ok := e.deliver(h, p)
			e.partial = nil
			if !ok {
				return nil
			}
			continue
		}
		h, p, rest, err := cp.ParseStreamFrame(b)
		if err == cp.ErrShort {
			e.partial = append([]byte(nil), b...)
			return nil
		}
		if err != nil {
			return err
		}
		if !e.deliver(h, p) {
			return nil
		}
		b = rest
	}
	return nil
}
func (e *epClient) read(allowShort bool) error {
	if e.fd < 0 || e.peerFIN {
		return nil
	}
	for i := 0; i < 16; i++ {
		if e.owner.tr != nil {
			e.owner.tr.ReadSyscalls.Add(1)
		}
		n, err := unix.Read(e.fd, e.owner.scratch)
		if n > 0 {
			if e.owner.tr != nil {
				e.owner.tr.ReadData.Add(1)
				e.owner.tr.ReadBytes.Add(int64(n))
			}
			if err := e.consume(e.owner.scratch[:n]); err != nil {
				if errors.Is(err, cp.ErrChecksum) {
					e.c.m.ServerChecksum.Add(1)
				}
				return err
			}
			if e.fd < 0 {
				return nil
			}
			if allowShort && err == nil && n < len(e.owner.scratch) {
				if e.owner.tr != nil {
					e.owner.tr.ReadShort.Add(1)
				}
				return nil
			}
		}
		if err == unix.EINTR {
			continue
		}
		if err == unix.EAGAIN {
			return nil
		}
		if err != nil {
			if errors.Is(err, unix.ECONNRESET) {
				e.c.m.Resets.Add(1)
			}
			return err
		}
		if n == 0 {
			if !e.endPending || len(e.partial) > 0 {
				e.c.m.EOFBeforeEnd.Add(1)
				return errors.New("EOF before validated complete END")
			}
			e.peerFIN = true
			return e.finishWrite()
		}
	}
	if !e.readQueued {
		e.readQueued = true
		e.owner.readReady = append(e.owner.readReady, e)
	}
	return nil
}
func (l *epLoop) service(e *epClient, read, write, allowShort bool) {
	if e.fd < 0 {
		return
	}
	if write {
		if err := e.flush(); err != nil {
			e.c.m.WriteErrors.Add(1)
			e.c.fail(err)
			return
		}
	}
	if read {
		if err := e.read(allowShort); err != nil {
			e.c.fail(err)
		}
	}
}

// epPhase returns the verifier DATA phase from the same per-session slot grid
// the server uses (see protocol.TimerPhase).
func epPhase(id uint64, interval int64) int64 {
	return protocol.TimerPhase(id, interval)
}
func (d *driver) runEpoll(clients []*client) (runErr error) {
	epfd, err := unix.EpollCreate1(unix.EPOLL_CLOEXEC)
	if err != nil {
		d.finish(clients, d.closing, true)
		return err
	}
	defer unix.Close(epfd)
	l := &epLoop{d: d, clients: clients, epfd: epfd, shortRead: os.Getenv("CONTINUUM_SHORT_READ") == "1", dynamicOut: os.Getenv("CONTINUUM_DYNAMIC_OUT") == "1", bucketTimers: os.Getenv("CONTINUUM_VERIFIER_BUCKETS") == "1", scratch: make([]byte, 64<<10), payload: make([]byte, d.cfg.Payload), frame: make([]byte, 0, cp.HeaderSize+d.cfg.Payload), ackFrame: make([]byte, 0, cp.HeaderSize+32)}
	l.lateCoalesce = os.Getenv("CONTINUUM_VERIFIER_LATE_COALESCE") == "1"
	if os.Getenv("CONTINUUM_LOADGEN_TRACE") == "1" {
		l.tr = &loopTrace{}
	}
	d.loop.Store(l)
	defer d.loop.Store(nil)
	defer func() {
		for _, c := range clients {
			if c != nil && c.ep != nil && c.ep.fd >= 0 {
				if runErr != nil {
					c.fail(runErr)
				} else {
					c.fail(errors.New("unfinished epoll client"))
				}
			}
		}
	}()
	for i, c := range clients {
		if c == nil || c.ep == nil {
			return errors.New("missing established epoll socket")
		}
		e := c.ep
		e.owner = l
		if !e.sameIdentity() {
			c.m.CookieChanges.Add(1)
			return errors.New("TCP identity changed during loadgen adoption")
		}
		e.token = int32(i + 1)
		events := uint32(unix.EPOLLIN | unix.EPOLLOUT | unix.EPOLLRDHUP | unix.EPOLLET)
		if l.dynamicOut {
			events &^= unix.EPOLLOUT
		}
		ev := unix.EpollEvent{Events: events, Fd: e.token}
		if err := unix.EpollCtl(epfd, unix.EPOLL_CTL_ADD, e.fd, &ev); err != nil {
			return err
		}
	}
	var events [256]unix.EpollEvent
	eventHead, eventEnd := 0, 0
	var armed, stopping, ready bool
	var stopDeadline, endDeadline time.Time
	for d.m.Finished.Load() < int64(len(clients)) {
		select {
		case <-d.abortCh:
			return errors.New("epoll benchmark aborted")
		default:
		}
		if !armed && !stopping {
			select {
			case <-d.startTraffic:
				armed = true
				now := monoNow()
				for _, c := range clients {
					if c.ep.fd >= 0 {
						c.ep.next = protocol.AlignSlot(now, epPhase(c.session, int64(c.interval)), int64(c.interval))
						c.window.origin = c.ep.next
						l.updateTimer(c.ep)
					}
				}
			default:
			}
		}
		if !stopping {
			select {
			case <-d.stopSend:
				stopping = true
				l.stopping = true
				d.stopRequested.Store(true)
				stopDeadline = time.Now().Add(60 * time.Second)
				for _, c := range clients {
					if c == nil || c.ep == nil {
						continue
					}
					if err := c.ep.flushPendingAck(); err != nil {
						c.m.WriteErrors.Add(1)
						c.fail(err)
					}
				}
			default:
			}
		}
		if stopping && !ready {
			if l.pendingData == 0 && d.m.ClientSent.Load() == d.m.ClientFramesAcked.Load() {
				d.drainState.Store(1)
				ready = true
				endDeadline = time.Now().Add(d.cfg.EndTimeout)
			} else if time.Now().After(stopDeadline) {
				d.drainState.Store(2)
				return errors.New("epoll pending DATA before drain")
			}
		}
		if ready && time.Now().After(endDeadline) {
			return errors.New("epoll END deadline")
		}
		tr := l.tr
		var itStart, timerStart, readyStart, waitStart, eventStart time.Time
		var timersDone, eventsDone, rrDone, rwDone int64
		if tr != nil {
			itStart = time.Now()
			timerStart = itStart
		}
		if armed && !stopping {
			limit := time.Now().Add(time.Millisecond)
			now := monoNow()
			for n := 0; n < 256; n++ {
				if n%8 == 0 {
					if !time.Now().Before(limit) {
						break
					}
					now = monoNow()
				}
				e := l.dueTimer(now)
				if e == nil {
					break
				}
				if e.fd >= 0 {
					e.generate(now)
				} else {
					l.removeTimer(e)
				}
				timersDone++
			}
		}
		// Bound each phase independently; pending work is not discarded.
		// A large ready burst cannot monopolize all subsequent timer slots.
		if tr != nil {
			readyStart = time.Now()
		}
		if l.lateCoalesce {
			l.lateCoalesceBudget = 32
		}
		rrDone = int64(l.serviceQueue(true))
		rwDone = int64(l.serviceQueue(false))
		if tr != nil {
			t := time.Since(timerStart).Nanoseconds()
			tr.TimerNs.Add(t)
			tr.ReadyNs.Add(time.Since(readyStart).Nanoseconds())
		}
		if eventHead == eventEnd {
			timeout := 5
			if len(l.readReady) > 0 || len(l.writeReady) > 0 {
				timeout = 0
			}
			if deadline, ok := l.timerDeadline(); !stopping && ok {
				delta := deadline - monoNow()
				if delta <= 0 {
					timeout = 0
				} else {
					timeout = min(timeout, int((delta+999999)/1000000))
				}
			}
			if tr != nil {
				waitStart = time.Now()
			}
			n, err := unix.EpollWait(epfd, events[:], timeout)
			if tr != nil {
				tr.EpollCalls.Add(1)
				tr.EpollTimeoutMs.Add(int64(timeout))
				tr.EpollEvents.Add(int64(n))
				if n == 0 {
					tr.EpollZero.Add(1)
				}
				tr.WaitNs.Add(time.Since(waitStart).Nanoseconds())
			}
			if err == unix.EINTR {
				continue
			}
			if err != nil {
				return err
			}
			eventHead, eventEnd = 0, n
		}
		if tr != nil {
			eventStart = time.Now()
		}
		limit := time.Now().Add(time.Millisecond)
		for n := 0; eventHead < eventEnd && n < 128; n++ {
			if n > 0 && n%8 == 0 && !time.Now().Before(limit) {
				break
			}
			ev := events[eventHead]
			eventHead++
			eventsDone++
			i := int(ev.Fd) - 1
			if i < 0 || i >= len(clients) {
				return fmt.Errorf("invalid epoll client token %d", i)
			}
			e := clients[i].ep
			if e.fd < 0 {
				continue
			}
			if ev.Events&unix.EPOLLOUT != 0 {
				e.blocked = false
			}
			l.service(e, ev.Events&(unix.EPOLLIN|unix.EPOLLRDHUP|unix.EPOLLHUP|unix.EPOLLERR) != 0, ev.Events&unix.EPOLLOUT != 0, l.shortRead && ev.Events&(unix.EPOLLRDHUP|unix.EPOLLHUP|unix.EPOLLERR) == 0)
		}
		if tr != nil {
			tr.Iterations.Add(1)
			tr.Timers.Add(timersDone)
			tr.Events.Add(eventsDone)
			tr.ReadyRead.Add(rrDone)
			tr.ReadyWrite.Add(rwDone)
			tr.EventNs.Add(time.Since(eventStart).Nanoseconds())
			tr.IterationNs.Add(time.Since(itStart).Nanoseconds())
			atomicMax(&tr.MaxReadyRead, int64(len(l.readReady)))
			atomicMax(&tr.MaxReadyWrite, int64(len(l.writeReady)))
			atomicMax(&tr.MaxQueued, int64(l.queued))
			atomicMax(&tr.MaxPendingData, int64(l.pendingData))
		}
	}
	if !ready {
		return errors.New("all sockets ended before coordinated drain")
	}
	return nil
}

// Slice queues by count AND elapsed time. Remove an entry before service;
// service may append the same client to the tail if it exhausts its budget.
func (l *epLoop) serviceQueue(read bool) int {
	queue := &l.writeReady
	if read {
		queue = &l.readReady
	}
	limit := time.Now().Add(time.Millisecond)
	initial := min(len(*queue), 128)
	served := 0
	for n := 0; n < initial; n++ {
		if n > 0 && n%8 == 0 && !time.Now().Before(limit) {
			break
		}
		e := (*queue)[0]
		(*queue)[0] = nil
		*queue = (*queue)[1:]
		if read {
			e.readQueued = false
		} else {
			e.writeQueued = false
		}
		l.service(e, read, !read, false)
		served++
	}
	if len(*queue) == 0 {
		*queue = nil
	}
	return served
}

// ClientSocketSample is diagnostic-only kernel socket memory direction
// accounting. FDs are owned by the loop; during traffic they remain open.
type ClientSocketSample struct {
	Index            int    `json:"index"`
	Session          uint64 `json:"session"`
	RecvAllocated    uint64 `json:"recv_allocated_bytes"`
	RecvLimit        uint64 `json:"recv_limit_bytes"`
	WriteAllocated   uint64 `json:"write_allocated_bytes"`
	SendLimit        uint64 `json:"send_limit_bytes"`
	ForwardAllocated uint64 `json:"forward_allocated_bytes"`
	WriteQueued      uint64 `json:"write_queued_bytes"`
	RecvQueue        int    `json:"recv_queue_bytes"`
	SendQueue        int    `json:"send_queue_bytes"`
	OutLen           int    `json:"out_len"`
	PartialLen       int    `json:"partial_len"`
	Blocked          bool   `json:"blocked"`
	Error            string `json:"error,omitempty"`
}
type ClientSocketSampleSummary struct {
	Sampled             int                  `json:"sampled"`
	Errors              int                  `json:"errors"`
	ReceiveAllocated    uint64               `json:"receive_allocated_bytes"`
	ReceiveLimit        uint64               `json:"receive_limit_bytes"`
	WriteAllocated      uint64               `json:"write_allocated_bytes"`
	SendLimit           uint64               `json:"send_limit_bytes"`
	ForwardAllocated    uint64               `json:"forward_allocated_bytes"`
	WriteQueued         uint64               `json:"write_queued_bytes"`
	RecvQueue           int                  `json:"recv_queue_bytes"`
	SendQueue           int                  `json:"send_queue_bytes"`
	OutQueued           int                  `json:"out_queued_bytes"`
	MaxRecvAllocated    uint32               `json:"max_recv_allocated_bytes"`
	MaxForwardAllocated uint32               `json:"max_forward_allocated_bytes"`
	MaxRecvQueue        int                  `json:"max_recv_queue_bytes"`
	MaxSendQueue        int                  `json:"max_send_queue_bytes"`
	MaxOutLen           int                  `json:"max_out_len"`
	Samples             []ClientSocketSample `json:"samples,omitempty"`
}

func clientSocketMemory(fd int) ([9]uint32, error) {
	var v [9]uint32
	size := uint32(unsafe.Sizeof(v))
	_, _, errno := unix.Syscall6(unix.SYS_GETSOCKOPT, uintptr(fd), unix.SOL_SOCKET, unix.SO_MEMINFO, uintptr(unsafe.Pointer(&v)), uintptr(unsafe.Pointer(&size)), 0)
	if errno != 0 {
		return v, errno
	}
	if size != uint32(unsafe.Sizeof(v)) {
		return v, fmt.Errorf("unexpected SO_MEMINFO size %d", size)
	}
	return v, nil
}
func clientQueueBytes(fd int) (recvQ, sendQ int, err error) {
	v, err := unix.IoctlGetInt(fd, unix.TIOCINQ)
	if err != nil {
		return 0, 0, err
	}
	w, err := unix.IoctlGetInt(fd, unix.TIOCOUTQ)
	if err != nil {
		return v, 0, err
	}
	return v, w, nil
}
func (l *epLoop) sampleClientSockets(n int) ClientSocketSampleSummary {
	out := ClientSocketSampleSummary{}
	n = min(max(n, 0), 4096)
	for i, c := range l.clients {
		if out.Sampled+out.Errors >= n {
			break
		}
		if c == nil || c.ep == nil || c.ep.fd < 0 {
			continue
		}
		e := c.ep
		s := ClientSocketSample{Index: i, Session: c.session, OutLen: len(e.out), PartialLen: len(e.partial), Blocked: e.blocked}
		v, err := clientSocketMemory(e.fd)
		if err != nil {
			s.Error = err.Error()
			out.Errors++
			out.Samples = append(out.Samples, s)
			continue
		}
		rq, sq, qerr := clientQueueBytes(e.fd)
		if qerr != nil {
			s.Error = qerr.Error()
		}
		s.RecvAllocated = uint64(v[0])
		s.RecvLimit = uint64(v[1])
		s.WriteAllocated = uint64(v[2])
		s.SendLimit = uint64(v[3])
		s.ForwardAllocated = uint64(v[4])
		s.WriteQueued = uint64(v[5])
		s.RecvQueue = rq
		s.SendQueue = sq
		out.Sampled++
		out.ReceiveAllocated += s.RecvAllocated
		out.ReceiveLimit += s.RecvLimit
		out.WriteAllocated += s.WriteAllocated
		out.SendLimit += s.SendLimit
		out.ForwardAllocated += s.ForwardAllocated
		out.WriteQueued += s.WriteQueued
		out.RecvQueue += rq
		out.SendQueue += sq
		out.OutQueued += s.OutLen
		out.MaxRecvAllocated = max(out.MaxRecvAllocated, v[0])
		out.MaxForwardAllocated = max(out.MaxForwardAllocated, v[4])
		out.MaxRecvQueue = max(out.MaxRecvQueue, rq)
		out.MaxSendQueue = max(out.MaxSendQueue, sq)
		out.MaxOutLen = max(out.MaxOutLen, s.OutLen)
		if len(out.Samples) < 64 {
			out.Samples = append(out.Samples, s)
		}
	}
	return out
}
