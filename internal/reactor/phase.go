package reactor

import "github.com/aasheesh/continuum/internal/protocol"

// Spread sequential session IDs across the entire period, rather than
// clustering timers within a few microseconds. The verifier derives the same
// absolute slot grid over CLOCK_MONOTONIC (see protocol.TimerPhase), so the
// two directions' DATA slots sit a small fixed lead apart and a pending ACK
// can ride behind the slot-owning DATA frame.
func timerPhase(id, interval uint64) int64 {
	return protocol.TimerPhase(id, int64(interval))
}

func alignSlot(now, phase int64, interval uint64) int64 {
	return protocol.AlignSlot(now, phase, int64(interval))
}

// Preserve the original phase when late. Never resynchronize sessions at
// now+interval. The caller has just generated the frame for slot.
func advanceTimer(slot, now, interval int64) (next, missed int64) {
	next = slot + interval
	if next <= now {
		missed = (now-next)/interval + 1
		next += missed * interval
	}
	return
}
