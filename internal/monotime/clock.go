// Package monotime provides Linux CLOCK_MONOTONIC-domain timestamps without
// a kernel clock syscall in the hot path. Go's Linux monotonic time and
// CLOCK_MONOTONIC use the same source. Calibrate once per process against
// a tightly bracketed sample, retaining a direct-clock fallback.
package monotime

import (
	"time"

	"golang.org/x/sys/unix"
)

type anchor struct {
	at time.Time
	ns int64
	valid bool
}

func raw() int64 {
	var ts unix.Timespec
	if err:=unix.ClockGettime(unix.CLOCK_MONOTONIC,&ts);err!=nil {
		panic("CLOCK_MONOTONIC unavailable: "+err.Error())
	}
	return ts.Nano()
}

func calibrate() anchor {
	var best anchor
	width:=10*time.Microsecond
	for i:=0;i<64;i++ {
		before:=time.Now()
		ns:=raw()
		after:=time.Now()
		if span:=after.Sub(before);span>=0 && span<width {
			width=span
			best=anchor{at:before.Add(span/2),ns:ns,valid:true}
		}
	}
	return best
}

var origin=calibrate()

// Now remains in the kernel's absolute monotonic domain, which is required
// for session deadlines and latency samples transferred across processes.
func Now() int64 {
	if !origin.valid {return raw()}
	return origin.ns+time.Since(origin.at).Nanoseconds()
}
