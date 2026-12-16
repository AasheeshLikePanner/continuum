package protocol

// TimerPhase returns a session's send phase inside one interval. The server
// and the verifier derive their absolute DATA slots from the same function
// over the shared CLOCK_MONOTONIC grid, with a small fixed lead split evenly
// between the two directions. When the earlier direction's DATA arrives, the
// later side's acknowledgement is still pending at its own DATA slot, so both
// frames leave in one TCP write. The phase distribution across the interval
// stays uniform.
func TimerPhase(id uint64, interval int64) int64 {
	if interval <= 0 {
		return 0
	}
	z := id + 0x9e3779b97f4a7c15
	z = (z ^ (z >> 30)) * 0xbf58476d1ce4e5b9
	z = (z ^ (z >> 27)) * 0x94d049bb133111eb
	z ^= z >> 31
	phase := int64(z % uint64(interval))
	lead := int64(2 * 1000 * 1000)
	if lead > interval/4 {
		lead = interval / 4
	}
	if id&1 == 0 {
		phase += lead
	} else {
		phase -= lead
	}
	phase %= interval
	if phase < 0 {
		phase += interval
	}
	return phase
}

// AlignSlot returns the smallest timestamp >= now congruent to phase modulo
// interval. Processes sharing CLOCK_MONOTONIC compute the same absolute slot.
func AlignSlot(now, phase, interval int64) int64 {
	if interval <= 0 {
		return now
	}
	d := (phase - now) % interval
	if d < 0 {
		d += interval
	}
	return now + d
}
