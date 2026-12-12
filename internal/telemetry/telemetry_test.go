package telemetry

import (
	"testing"
)

func TestHistogramObservationsAndPercentiles(t *testing.T) {
	h := NewHistogram("test")
	h.Observe(-1) // negative is ignored, never clamped
	if h.Total.Load() != 0 {
		t.Fatal("negative observation accepted")
	}
	h.Observe(500)
	h.Observe(1200)
	v := h.Snapshot()
	if v.Count != 2 || v.MinNs != 500 || v.MaxNs != 1200 {
		t.Fatalf("snapshot=%+v", v)
	}
	if v.P50Ns != 1_000 {
		t.Fatalf("p50=%d want bucket upper 1000", v.P50Ns)
	}
	if v.P99Ns != 2_000 {
		t.Fatalf("p99=%d want bucket upper 2000", v.P99Ns)
	}
	if len(v.Buckets) == 0 {
		t.Fatal("bucket counts missing")
	}
	var total int64
	for _, b := range v.Buckets {
		total += b.Count
	}
	if total != 2 {
		t.Fatalf("bucket total=%d", total)
	}
}

func TestHistogramStateMerge(t *testing.T) {
	a := NewHistogram("latency")
	a.Observe(1_000_000)
	b := NewHistogram("latency")
	b.Observe(2_000_000)
	b.Observe(3_000_000)
	if err := a.MergeState(b.State()); err != nil {
		t.Fatalf("merge: %v", err)
	}
	v := a.Snapshot()
	if v.Count != 3 || v.MaxNs != 3_000_000 {
		t.Fatalf("merged=%+v", v)
	}

	bad := b.State()
	bad.Bounds[0]++
	if err := a.MergeState(bad); err == nil {
		t.Fatal("mismatched bucket layout accepted")
	}
	bad = b.State()
	bad.Total = -1
	if err := a.MergeState(bad); err == nil {
		t.Fatal("negative counts accepted")
	}
	bad = b.State()
	bad.Counts[0] = -1
	if err := a.MergeState(bad); err == nil {
		t.Fatal("negative bucket accepted")
	}
}

func TestHistogramMaxAndMinAcrossMerges(t *testing.T) {
	a := NewHistogram("x")
	a.Observe(100)
	b := NewHistogram("x")
	b.Observe(50)
	b.Observe(900)
	if err := a.MergeState(b.State()); err != nil {
		t.Fatal(err)
	}
	v := a.Snapshot()
	if v.MinNs != 50 || v.MaxNs != 900 {
		t.Fatalf("min=%d max=%d", v.MinNs, v.MaxNs)
	}
}
