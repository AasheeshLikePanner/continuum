package reactor

import "testing"

func TestTimerPhaseDistribution(t *testing.T) {
	const interval = uint64(1000000000)
	var buckets [100]int
	for i := uint64(0); i < 100000; i++ {
		p := timerPhase(i, interval)
		if p < 0 || uint64(p) >= interval {
			t.Fatal("phase out of range")
		}
		buckets[p/10000000]++
	}
	for i, n := range buckets {
		if n < 800 || n > 1200 {
			t.Fatalf("bucket %d has %d timers", i, n)
		}
	}
}

func TestAdvanceTimerPreservesPhase(t *testing.T) {
	for _, tt := range []struct{ slot, now, interval, next, missed int64 }{
		{17, 17, 100, 117, 0},
		{17, 116, 100, 117, 0},
		{17, 117, 100, 217, 1},
		{17, 369, 100, 417, 3},
		{17, 10017, 100, 10117, 100},
	} {
		next, missed := advanceTimer(tt.slot, tt.now, tt.interval)
		if next != tt.next || missed != tt.missed || (next-tt.slot)%tt.interval != 0 {
			t.Fatalf("%+v: next=%d missed=%d", tt, next, missed)
		}
	}
}
