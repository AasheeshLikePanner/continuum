package monotime

import (
	"testing"
	"time"
)

func TestMonotonicDomainAndOrdering(t *testing.T) {
	const uncertainty=int64(10*time.Microsecond)
	last:=Now()
	for i:=0;i<10000;i++ {
		a:=raw()
		n:=Now()
		z:=raw()
		if n<a-uncertainty || n>z+uncertainty {t.Fatalf("not in kernel domain: %d outside [%d,%d]",n,a,z)}
		if n<last {t.Fatalf("clock moved backward")}
		last=n
	}
}

var sink int64
func BenchmarkClock(b *testing.B) {
	b.Run("raw",func(b *testing.B){for i:=0;i<b.N;i++{sink=raw()}})
	b.Run("calibrated",func(b *testing.B){for i:=0;i<b.N;i++{sink=Now()}})
}
