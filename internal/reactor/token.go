package reactor

import (
	"fmt"

	"github.com/aasheesh/continuum/internal/session"
)

// Epoll user data is 32 bits in the Linux ABI used by golang.org/x/sys (and
// interpreted as an fd by newer kernels), so ownership tokens are packed into
// a uint32: 2 kind bits, 20 slot bits (1,048,575 sessions per reactor) and 10
// generation bits. Each reactor has its own epoll instance, so the slot space
// only has to cover one reactor's connections.
const (
	tokenKindSession = 1
	tokenKindWake    = 2
	tokenKindListen  = 3

	slotBits = 20
	slotMask = (1 << slotBits) - 1
	genMask  = (1 << 10) - 1
	kindMask = 3

	maxSlots = 1 << slotBits
)

// makeToken builds a non-reusable epoll event token. The generation changes on
// every session-slot allocation, so a stale event or ready-queue entry can
// never resolve to a newly accepted connection that happens to reuse the fd.
func makeToken(kind uint8, slot uint32, gen uint32) uint32 {
	return (uint32(kind) & kindMask) | (slot&slotMask)<<2 | (gen&genMask)<<(2+slotBits)
}

func tokenKind(t uint32) uint8        { return uint8(t & kindMask) }
func tokenSlot(t uint32) uint32       { return (t >> 2) & slotMask }
func tokenGeneration(t uint32) uint32 { return (t >> (2 + slotBits)) & genMask }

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
