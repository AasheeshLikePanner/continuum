package reactor

// Spread sequential session IDs across the entire period, rather than
// clustering timers within a few microseconds.
func timerPhase(id, interval uint64) int64 {
	z := id + 0x9e3779b97f4a7c15
	z = (z ^ (z >> 30)) * 0xbf58476d1ce4e5b9
	z = (z ^ (z >> 27)) * 0x94d049bb133111eb
	z ^= z >> 31
	return int64(z % interval)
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
