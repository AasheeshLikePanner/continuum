package reactor

import (
	"fmt"

	"golang.org/x/sys/unix"

	"github.com/aasheesh/continuum/internal/session"
)

// Linux epoll_event contains 64 bits of user data. x/sys exposes them
// as Fd and Pad. Both words are opaque to epoll; using only Fd would
// truncate the generation and allow stale tokens to collide after 1024
// allocations. The 42-bit generation is never reused by a reactor.
const (
	tokenKindSession = 1
	tokenKindWake    = 2
	tokenKindListen  = 3

	slotBits = 20
	slotMask = (1 << slotBits) - 1
	genMask  = (1 << 42) - 1
	kindMask = 3

	maxSlots = 1 << slotBits
)

// makeToken builds a non-reusable epoll event token. The generation changes on
// every session-slot allocation, so a stale event or ready-queue entry can
// never resolve to a newly accepted connection that happens to reuse the fd.
func makeToken(kind uint8, slot uint32, gen uint64) uint64 {
	return (uint64(kind) & kindMask) | (uint64(slot)&slotMask)<<2 | (gen&genMask)<<(2+slotBits)
}

func tokenKind(t uint64) uint8 { return uint8(t & kindMask) }
func tokenSlot(t uint64) uint32 { return uint32((t >> 2) & slotMask) }
func tokenGeneration(t uint64) uint64 { return (t >> (2 + slotBits)) & genMask }

func eventToken(ev unix.EpollEvent) uint64 {
	return uint64(uint32(ev.Fd)) | uint64(uint32(ev.Pad))<<32
}

func tokenEvent(events uint32, token uint64) unix.EpollEvent {
	return unix.EpollEvent{Events: events, Fd: int32(uint32(token)), Pad: int32(uint32(token >> 32))}
}

// Prepared is a quiesced connection whose fd and durable state have been
// handed from a reactor to the migration coordinator. The coordinator owns the
// fd and MUST either transfer it or call Close exactly once.
type Prepared struct {
	FD           int
	SessionID    uint64
	Generation   uint32
	Snapshot     []byte
	QuiesceStart int64
}

func (p *Prepared) Close() {
	if p.FD >= 0 {
		_ = closeFD(p.FD)
		p.FD = -1
	}
}

// Adopted is a validated session delivered to a reactor by a new owner. The
// reactor takes ownership of FD on success; on failure it must close it.
type Adopted struct {
	FD    int
	State session.State
}

func (a *Adopted) Close() {
	if a.FD >= 0 {
		_ = closeFD(a.FD)
		a.FD = -1
	}
}

func (p Prepared) String() string {
	return fmt.Sprintf("session=%d gen=%d fd=%d snapshot=%dB", p.SessionID, p.Generation, p.FD, len(p.Snapshot))
}
