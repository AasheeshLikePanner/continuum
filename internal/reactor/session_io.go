package reactor

import (
	"errors"
	"fmt"

	"golang.org/x/sys/unix"

	"github.com/aasheesh/continuum/internal/protocol"
	"github.com/aasheesh/continuum/internal/session"
)

var protocolErrDigest = errors.New("protocol: payload pattern mismatch")

// Session is reactor-private. No method on this type is called from another
// goroutine; ownership moves only by quiescing the whole connection.
type Session struct {
	session.State

	fd    int
	slot  uint32
	activeIndex uint32 // index in the compact active-slot vector
	gen   uint64
	token uint64
	cookie uint64

	timerIndex int
	timerBucket *deadlineBucket
	timerPrev,timerNext *Session
	queued     bool
	readyRead bool // pending explicit read work on the local ready queue
	readPaused bool
	budgetPaused bool // stopped by the global queued-bytes budget
	writeBlocked bool // only set after EAGAIN; cleared on EPOLLOUT
	writeWatched bool // registration state local to this reactor
	removed    bool
	closed     bool
	draining   bool

	migratedPending bool
	endSent         bool
	endHalfClosed bool // drain only; never migrates
	lastRecvAt      int64 // CLOCK_MONOTONIC ns when the last read returned
}

func (s *Session) clearReady()   { s.queued = false; s.readyRead=false }
func (s *Session) clearMigratedNeed() {}

func (r *Reactor) consume(s *Session, buf []byte) error {
	for len(buf) > 0 || len(s.State.Partial) > 0 {
		if len(s.State.Partial) > 0 {
			// Complete and validate the header before copying body bytes.
			if len(s.State.Partial) < protocol.HeaderSize {
				want := min(protocol.HeaderSize-len(s.State.Partial), len(buf))
				s.State.Partial = append(s.State.Partial, buf[:want]...)
				buf = buf[want:]
				if len(s.State.Partial) < protocol.HeaderSize {
					return nil
				}
			}
			h, err := protocol.DecodeHeader(s.State.Partial)
			if err != nil {
				return err
			}
			need := protocol.FrameSize(h) - len(s.State.Partial)
			if need < 0 {
				return protocol.ErrShortFrame
			}
			want := min(need, len(buf))
			s.State.Partial = append(s.State.Partial, buf[:want]...)
			buf = buf[want:]
			if want < need {
				return nil
			}
			h, payload, _, err := protocol.ParseFrame(s.State.Partial)
			if err != nil {
				return err
			}
			if err := r.handleFrame(s, h, payload); err != nil {
				return err
			}
			s.State.Partial = nil
			continue
		}
		h, payload, rest, err := protocol.ParseFrame(buf)
		if err == protocol.ErrShortFrame {
			// ParseFrame already validated any complete header and its size.
			s.State.Partial = append([]byte(nil), buf...)
			return nil
		}
		if err != nil {
			return err
		}
		if err := r.handleFrame(s, h, payload); err != nil {
			return err
		}
		buf = rest
	}
	return nil
}

func (r *Reactor) handleFrame(s *Session, h protocol.Header, payload []byte) error {
	switch h.Type {
	case protocol.TypeHello:
		if s.State.Welcomed() {
			return fmt.Errorf("protocol: duplicate hello")
		}
		if h.SessionID != 0 {
			return fmt.Errorf("protocol: hello session must be zero")
		}
		hello, err := protocol.DecodeHello(payload)
		if err != nil {
			return err
		}
		s.State.ClientID = hello.ClientID
		s.State.SetFlag(session.FlagWelcomed, true)
		if !r.sendWelcome(s) {
			return fmt.Errorf("protocol: welcome write failed")
		}
		if r.trafficArmed {
			now := monoNow()
			phase := timerPhase(s.SessionID, s.State.IntervalNanos)
			s.State.NextSendAt = now + phase
			r.updateTimer(s)
		}
		return nil

	case protocol.TypeData:
		if !s.State.Welcomed() {
			return fmt.Errorf("protocol: data before hello")
		}
		if h.SessionID != s.SessionID {
			return fmt.Errorf("%w: data session", protocol.ErrBadSession)
		}
		if h.Sequence != s.State.ExpectedIn {
			return fmt.Errorf("%w: got %d want %d", protocol.ErrBadSequence, h.Sequence, s.State.ExpectedIn)
		}
		if len(payload) != r.cfg.PayloadBytes {
			return fmt.Errorf("%w: payload length", protocol.ErrBadPayload)
		}
		digest, ok := protocol.CheckPayloadAndDigest(s.State.AckDigest, payload, s.SessionID, protocol.DirClientToServer, h.Sequence)
		if !ok {
			return protocolErrDigest
		}
		s.State.AckDigest = digest
		s.State.ExpectedIn++
		s.State.SetFlag(session.FlagPendingAck, true)
		r.addClientFrames(1)
		return nil

	case protocol.TypeAck:
		if !s.State.Welcomed() {
			return fmt.Errorf("protocol: ack before hello")
		}
		if h.SessionID != s.SessionID {
			return fmt.Errorf("%w: ack session", protocol.ErrBadSession)
		}
		ack, err := protocol.DecodeAck(payload)
		if err != nil {
			return err
		}
		if s.State.NextOut == 0 {
			return fmt.Errorf("%w: ack for empty stream", protocol.ErrBadSequence)
		}
		if ack.Sequence >= s.State.NextOut {
			return fmt.Errorf("%w: ack %d >= next %d", protocol.ErrBadSequence, ack.Sequence, s.State.NextOut)
		}
		// Only the digest for the latest originated DATA is retained. A
		// matching cumulative ACK proves that entire outbound prefix.
		if ack.Sequence==s.State.NextOut-1 {
			if ack.Digest!=s.State.OutDigest{return protocol.ErrDigest}
			s.State.SetFlag(session.FlagFinalAckVerified,true)
		}
		if ack.Sequence > s.State.LastAckedOut {
			s.State.LastAckedOut = ack.Sequence
		}
		r.addAcksReceived(1)
		return nil

	default:
		return fmt.Errorf("%w: client sent type %d", protocol.ErrBadType, h.Type)
	}
}

func (r *Reactor) sendWelcome(s *Session) bool {
	w := protocol.Welcome{
		ProtocolVersion: protocol.Version,
		SnapshotVersion: session.SnapshotVersion,
		SessionID:       s.SessionID,
		ServerCookie:    s.cookie,
		IntervalNanos:   uint64(s.State.IntervalNanos),
		PayloadBytes:    s.State.PayloadBytes,
		PID:             r.cfg.PID,
		Incarnation:     r.cfg.Incarnation,
		Build:           r.cfg.Build,
	}
	payload := w.AppendTo(r.controlBuf[:0])
	frame := protocol.AppendFrame(r.frameBuf[:0], protocol.TypeWelcome, 0, s.SessionID, 0, payload)
	return r.sendFrame(s, frame)
}

func (r *Reactor) generateData(s *Session, now int64) {
	if s.closed || s.removed || s.State.Drain() || s.State.PeerClosed() || !s.State.Welcomed() {
		return
	}
	// An ACK deferred for this slot (see canDeferAck) rides in the same TCP
	// write ahead of the DATA frame.
	combine := s.State.PendingAck() && s.State.ExpectedIn > 0
	var acked uint64
	var ackRecv int64
	if combine {
		acked = s.State.ExpectedIn - 1
		ackRecv = s.lastRecvAt
		if ackRecv == 0 || ackRecv > now {
			ackRecv = now
		}
	}
	if s.State.Out != nil && len(s.State.Out) >= r.cfg.OutHigh {
		r.advanceDataSlot(s, now, false)
		if combine {
			r.flushAck(s)
		}
		return
	}
	if s.State.Out == nil && r.stats.Counters.QueuedBytes.Load() > r.cfg.GlobalQueuedMax {
		r.advanceDataSlot(s, now, false)
		if combine {
			r.flushAck(s)
		}
		return
	}
	frame := r.frameBuf[:0]
	if combine {
		payload := protocol.AckPayload{
			Sequence:   acked,
			Digest:     s.State.AckDigest,
			RecvMonoNs: ackRecv,
			AckMonoNs:  now,
		}.AppendTo(r.controlBuf[:0])
		frame = protocol.AppendFrame(frame, protocol.TypeAck, 0, s.SessionID, acked, payload)
	}
	frame, digest, ok := protocol.AppendDataFrame(frame, s.SessionID, s.State.NextOut, protocol.DirServerToClient, r.cfg.PayloadBytes, s.State.OutDigest)
	if !ok {
		r.closeSession(s, "invalid configured payload size")
		return
	}
	if !r.sendFrame(s, frame) {
		if s.closed {
			return
		}
		r.advanceDataSlot(s, now, false)
		if combine {
			r.flushAck(s)
		}
		return
	}
	if combine {
		s.State.LastAckSent = acked
		s.State.SetFlag(session.FlagPendingAck, false)
		r.addAcksSent(1)
		r.stats.Counters.CombinedWrites.Add(1)
	}
	s.State.OutDigest = digest
	s.State.NextOut++
	s.State.SetFlag(session.FlagFinalAckVerified, false)
	r.addServerFrames(1)

	r.advanceDataSlot(s, now, true)
}

// Even a blocked connection retains its original schedule. Retrying all
// blocked sockets at now+100ms creates synchronized retry bursts and counts
// retry attempts as offered slots. A failed current slot is missed exactly once.
func (r *Reactor) advanceDataSlot(s *Session, now int64, sent bool) {
	next, missed := advanceTimer(s.State.NextSendAt, now, int64(s.State.IntervalNanos))
	if !sent { missed++ }
	if missed > 0 { r.addMissedSchedules(missed) }
	s.State.NextSendAt = next
	r.updateTimer(s)
}

// sendFrame writes a serialized frame without splitting it across sessions.
// It preserves ordering: if bytes are already queued, the new frame is queued
// behind them. A partial write copies the unwritten tail into the bounded
// per-session output buffer.
func (r *Reactor) sendFrame(s *Session, frame []byte) bool {
	if s.closed || s.removed || s.fd < 0 {
		return false
	}
	if len(frame) > r.cfg.MaxOut { return false }
	if s.State.Out != nil {
		return r.appendOut(s, frame)
	}
	for {
		n, err := unix.Write(s.fd, frame)
		if n > 0 {
			r.addBytesOut(int64(n))
			frame = frame[n:]
		}
		if err == nil {
			if len(frame) == 0 {
				return true
			}
			continue
		}
		if err == unix.EINTR {
			continue
		}
		if err == unix.EAGAIN || err == unix.EWOULDBLOCK {
			s.writeBlocked = true
			if err := r.watchWrite(s, true); err != nil {
				r.closeSession(s, fmt.Sprintf("epoll write interest: %v", err))
				return false
			}
			return r.appendOut(s, frame)
		}
		r.closeSession(s, fmt.Sprintf("write frame: %v", err))
		return false
	}
}

func (r *Reactor) appendOut(s *Session, b []byte) bool {
	if len(s.State.Out)+len(b) > r.cfg.MaxOut {
		return false
	}
	wasEmpty := len(s.State.Out) == 0
	s.State.Out = append(s.State.Out, b...)
	r.stats.Counters.QueuedBytes.Add(int64(len(b)))
	// New userspace bytes do not create a kernel readiness edge.
	// Schedule explicitly unless an actual EAGAIN requires waiting.
	if wasEmpty && !s.writeBlocked { r.enqueueWrite(s) }
	return true
}

func (r *Reactor) flushAck(s *Session) {
	if s.closed || s.removed || !s.State.PendingAck() {
		return
	}
	if s.State.ExpectedIn == 0 {
		s.State.SetFlag(session.FlagPendingAck, false)
		return
	}
	now := monoNow()
	if r.canDeferAck(s, now) {
		return
	}
	acked := s.State.ExpectedIn - 1
	recv := s.lastRecvAt
	if recv == 0 || recv > now {
		recv = now
	}
	payload := protocol.AckPayload{
		Sequence:   acked,
		Digest:     s.State.AckDigest,
		RecvMonoNs: recv,
		AckMonoNs:  now,
	}.AppendTo(r.controlBuf[:0])
	frame := protocol.AppendFrame(r.frameBuf[:0], protocol.TypeAck, 0, s.SessionID, acked, payload)
	// Never wait for a future slot. The DATA frame may accompany this
	// immediate cumulative ACK only if its own unchanged slot is due.
	combined:=false
	var dataDigest uint64
	if r.canCombineDue(s,now,len(frame)){
		var ok bool
		frame,dataDigest,ok=protocol.AppendDataFrame(frame,s.SessionID,s.State.NextOut,protocol.DirServerToClient,r.cfg.PayloadBytes,s.State.OutDigest)
		combined=ok
	}
	if !r.sendFrame(s, frame) {
		// The out buffer is full. Stop reading more client frames until the
		// acknowledgement can be queued; the unacknowledged sequence state is
		// already durable and migratable.
		s.readPaused = true
		return
	}
	s.State.LastAckSent = acked
	s.State.SetFlag(session.FlagPendingAck, false)
	r.addAcksSent(1)
	if combined {
		s.State.OutDigest=dataDigest
		s.State.NextOut++
		s.State.SetFlag(session.FlagFinalAckVerified,false)
		r.addServerFrames(1)
		r.advanceDataSlot(s,now,true)
		r.stats.Counters.CombinedWrites.Add(1)
	}
}

const combineDeferWindow = int64(15 * 1000 * 1000)

// canDeferAck holds a pending acknowledgement for a few milliseconds until
// this session's own DATA slot fires, so the ACK and DATA leave in one write.
// The wait never exceeds combineDeferWindow, the slot is already armed and the
// session is unblocked and drained of queued output.
func (r *Reactor) canDeferAck(s *Session, now int64) bool {
	if !r.cfg.CombineDueData || s.closed || s.removed || s.draining || s.State.Drain() || s.State.PeerClosed() || !s.State.Welcomed() || s.migratedPending || s.readPaused || s.writeBlocked || len(s.State.Out) != 0 {
		return false
	}
	if s.State.NextSendAt <= now || s.State.NextSendAt-now > combineDeferWindow {
		return false
	}
	if r.cfg.BucketTimers {
		if s.timerBucket == nil {
			return false
		}
	} else if s.timerIndex < 0 {
		return false
	}
	return r.stats.Counters.QueuedBytes.Load() <= r.cfg.GlobalQueuedMax
}

func(r *Reactor)canCombineDue(s *Session,now int64,ackSize int)bool{
	if !r.cfg.CombineDueData||s.closed||s.removed||s.draining||s.State.Drain()||s.State.PeerClosed()||!s.State.Welcomed()||s.migratedPending||s.readPaused||s.writeBlocked||len(s.State.Out)!=0{return false}
	if s.State.NextSendAt<=0||s.State.NextSendAt>now{return false}
	if r.cfg.BucketTimers {if s.timerBucket==nil{return false}}else if s.timerIndex<0{return false}
	if ackSize+protocol.HeaderSize+r.cfg.PayloadBytes>r.cfg.MaxOut{return false}
	return r.stats.Counters.QueuedBytes.Load()<=r.cfg.GlobalQueuedMax
}

func (r *Reactor) maybeSendMigrated(s *Session) {
	if !s.migratedPending || s.closed || s.removed || s.State.Out != nil {
		return
	}
	m := protocol.Migrated{
		ServerCookie: s.cookie,
		PID:          r.cfg.PID,
		Incarnation:  r.cfg.Incarnation,
		Build:        r.cfg.Build,
	}
	frame := protocol.AppendFrame(r.frameBuf[:0], protocol.TypeMigrated, 0, s.SessionID, 0, m.AppendTo(r.controlBuf[:0]))
	if r.sendFrame(s, frame) {
		s.migratedPending = false
	}
}

func (r *Reactor) maybeFinalize(s *Session) {
	if s.closed || s.removed || !s.State.Drain() {
		if s.State.PeerClosed() && !s.State.Drain() && s.State.Out == nil && !s.State.PendingAck() {
			r.closeSession(s, "peer half-closed and flushed")
		}
		return
	}
	if s.State.Out != nil {
		return
	}
	if s.State.PendingAck() {
		r.flushAck(s)
		if s.State.PendingAck() || s.State.Out != nil {
			return
		}
	}
	if !s.endSent {
		frames := s.State.NextOut
		end := protocol.EndPayload{
			NextSequence: s.State.NextOut,
			Digest:       s.State.OutDigest,
			Frames:       frames,
			Bytes:        frames * uint64(s.State.PayloadBytes),
		}
		frame := protocol.AppendFrame(r.frameBuf[:0], protocol.TypeEnd, 0, s.SessionID, 0, end.AppendTo(r.controlBuf[:0]))
		s.endSent = true
		if !r.sendFrame(s, frame) {
			s.endSent = false
			return
		}
		if s.State.Out != nil {
			return
		}
	}
	// END is an application boundary, not a TCP close. Do not discard
	// peer ACKs still queued in the kernel. Send FIN and await peer FIN.
	if !s.endHalfClosed {
		if err:=unix.Shutdown(s.fd,unix.SHUT_WR);err!=nil{
			r.closeSession(s,fmt.Sprintf("write: drain shutdown: %v",err))
			return
		}
		s.endHalfClosed=true
	}
	if s.State.PeerClosed(){
		if s.State.NextOut>0 && s.State.Flags&session.FlagFinalAckVerified==0 {
			r.protocolClose(s,fmt.Errorf("protocol: peer FIN without final cumulative ACK"))
			return
		}
		r.closeSession(s,"drained")
	}
}

func (r *Reactor) peerEOF(s *Session) {
	if s.closed || s.removed {
		return
	}
	if len(s.State.Partial)>0 {
		r.protocolClose(s,fmt.Errorf("protocol: incomplete frame at EOF"))
		return
	}
	s.State.SetFlag(session.FlagPeerClosed, true)
	r.removeTimer(s)
	if s.State.PendingAck() {
		r.flushAck(s)
	}
	r.maybeFinalize(s)
}

func (r *Reactor) quiesce(n, maxBytes int) quiesceResult {
	var res quiesceResult
	if n <= 0 {
		res.active = r.sessions.len()
		return res
	}
	res.prepared = make([]Prepared,0,min(n,r.sessions.len()))
	used := 0
	var arena []byte
	if r.cfg.SnapshotArena{arena=make([]byte,0,min(max(0,maxBytes),min(n,r.sessions.len())*session.FixedSize))}
	for slot, s := range r.sessions.each {
		if n <= 0 {
			break
		}
		if s.closed || s.removed {
			continue
		}
		// No application I/O can execute on this session while the
		// owning reactor snapshots it. Include that time in handoff.
		quiesceStart:=monoNow()
		size:=session.FixedSize+len(s.State.Partial)+len(s.State.Out)
		if len(s.State.Partial)>protocol.MaxFrame||len(s.State.Out)>r.cfg.MaxOut{r.stats.Counters.ProtocolErrors.Add(1);continue}
		if len(res.prepared)>0 && used+size>maxBytes{break}
		var snap []byte
		var err error
		if r.cfg.SnapshotArena{
			start:=len(arena)
			arena,err=s.State.AppendSnapshot(arena,protocol.MaxFrame,r.cfg.MaxOut)
			if err==nil{snap=arena[start:len(arena):len(arena)]}
		}else{snap,err=s.State.Encode(protocol.MaxFrame,r.cfg.MaxOut)}
		if err!=nil{r.stats.Counters.ProtocolErrors.Add(1);continue}
		// Explicitly remove from epoll before the fd leaves this reactor.
		_ = unix.EpollCtl(r.epfd, unix.EPOLL_CTL_DEL, s.fd, nil)
		r.removeTimer(s)
		r.sessions.remove(slot)
		r.freeSlot(slot)
		r.active.Add(-1)
		r.stats.Counters.Active.Add(-1)
		s.removed = true
		s.queued = false
		if s.State.Out != nil {
			r.stats.Counters.QueuedBytes.Add(-int64(len(s.State.Out)))
		}
		fd := s.fd
		s.fd = -1
		res.prepared = append(res.prepared, Prepared{
			FD:           fd,
			SessionID:    s.SessionID,
			Generation:   s.State.Generation,
			Snapshot:     snap,
			QuiesceStart: quiesceStart,
		})
		s.State.Out = nil
		s.State.Partial = nil
		used += len(snap)
		n--
	}
	res.active = r.sessions.len()
	return res
}

func (r *Reactor) adoptBatch(batch []Adopted) error {
	return r.install(batch, true)
}

// restore returns a pre-commit snapshot to its original owner. It does not
// bump the ownership generation and does not emit a migrated marker.
func (r *Reactor) restore(batch []Adopted) error {
	return r.install(batch, false)
}

func (r *Reactor) install(batch []Adopted, bump bool) error {
	type pending struct {
		s  *Session
		fd int
	}
	created := make([]pending, 0, len(batch))
	fail := func(err error) error {
		for _, p := range created {
			r.closeSession(p.s, "adoption rollback")
		}
		return err
	}
	for i := range batch {
		a := batch[i]
		if a.FD < 0 {
			return fail(errors.New("reactor: adopt negative fd"))
		}
		if len(a.State.Partial) > protocol.MaxFrame || len(a.State.Out) > r.cfg.MaxOut {
			return fail(errors.New("reactor: adopted state exceeds bounds"))
		}
		gen := a.State.Generation
		if bump {
			gen++
			if gen == 0 {
				gen = 1
			}
		}
		slot, tgen, tok, err := r.allocSlot()
		if err != nil { return fail(err) }
		s := &Session{
			State:      a.State,
			fd:         a.FD,
			slot:       slot,
			gen:        tgen,
			token:      tok,
			timerIndex: -1,
		}
		s.State.Generation = gen
		cookie, err := unix.GetsockoptUint64(a.FD, unix.SOL_SOCKET, soCookie)
		if err == nil {
			s.cookie = cookie
		}
		if err := r.addEpoll(s); err != nil {
			r.freeSlot(slot)
			_ = closeFD(a.FD)
			batch[i].FD = -1
			return fail(err)
		}
		r.sessions.put(slot,s)
		if s.State.Out != nil { r.stats.Counters.QueuedBytes.Add(int64(len(s.State.Out))) }
		r.active.Add(1)
		r.stats.Counters.AdoptedIn.Add(1)
		r.stats.Counters.Active.Add(1)
		batch[i].FD = -1 // reactor owns it now
		created = append(created, pending{s: s, fd: a.FD})
		if bump {
			s.State.SetFlag(session.FlagPendingAck, s.State.PendingAck())
			s.migratedPending = s.State.Welcomed() && !s.State.Drain()
		}
		if s.State.Welcomed() && !s.State.Drain() {
			if s.State.NextSendAt == 0 {
				s.State.NextSendAt = monoNow()
			}
			r.updateTimer(s)
		}
		r.enqueueReady(s)
	}
	return nil
}
