// Package telemetry contains counters and latency distributions sampled by the
// runtime. Nothing in this package invents observations: a metric moves only
// when the code path that performs the work records it.
package telemetry

import (
	"encoding/json"
	"fmt"
	"io"
	"math"
	"os"
	"runtime"
	"runtime/metrics"
	"sort"
	"strconv"
	"strings"
	"sync/atomic"
	"time"
)

// Histogram is a fixed logarithmic histogram. Buckets are upper bounds in
// nanoseconds; Percentile returns the bucket's upper bound, never an
// interpolation that would look more precise than the data.
type Histogram struct {
	name    string
	bounds  []int64
	counts  []atomic.Int64
	Total   atomic.Int64
	Sum     atomic.Int64
	Max     atomic.Int64
	Min     atomic.Int64
}

func NewHistogram(name string) *Histogram {
	bounds := []int64{
		1_000, 2_000, 5_000, 10_000, 20_000, 50_000,
		100_000, 200_000, 500_000, 1_000_000, 2_000_000, 3_000_000,
		5_000_000, 7_500_000, 10_000_000, 15_000_000, 20_000_000,
		30_000_000, 40_000_000, 50_000_000, 60_000_000, 75_000_000,
		90_000_000, 100_000_000, 125_000_000, 150_000_000, 200_000_000,
		250_000_000, 300_000_000, 400_000_000, 500_000_000, 750_000_000,
		1_000_000_000, 1_500_000_000, 2_000_000_000, 3_000_000_000,
		5_000_000_000, 10_000_000_000, 30_000_000_000, 60_000_000_000,
	}
	return &Histogram{name: name, bounds: bounds, counts: make([]atomic.Int64, len(bounds))}
}

func (h *Histogram) Observe(v int64) {
	if v < 0 {
		return
	}
	h.Total.Add(1)
	h.Sum.Add(v)
	for {
		m := h.Max.Load()
		if v <= m || h.Max.CompareAndSwap(m, v) {
			break
		}
	}
	for {
		m := h.Min.Load()
		if (m != 0 && v >= m) || h.Min.CompareAndSwap(m, v) {
			break
		}
	}
	i := sort.Search(len(h.bounds), func(i int) bool { return v <= h.bounds[i] })
	if i == len(h.bounds) {
		i = len(h.bounds) - 1
	}
	h.counts[i].Add(1)
}

type BucketView struct {
	UpperNs int64 `json:"upper_ns"`
	Count   int64 `json:"count"`
}

// BucketRange is the interval a percentile falls in. LowNs is the previous
// bucket bound (0 for the first bucket); HighNs is the bucket bound returned by
// P99Ns and friends. Without this, a coarse bucket looks like an exact value.
type BucketRange struct {
	LowNs  int64 `json:"low_ns"`
	HighNs int64 `json:"high_ns"`
}

type HistogramView struct {
	Count   int64        `json:"count"`
	SumNs   int64        `json:"sum_ns"`
	MinNs   int64        `json:"min_ns"`
	MaxNs   int64        `json:"max_ns"`
	P50Ns   int64        `json:"p50_ns"`
	P95Ns   int64        `json:"p95_ns"`
	P99Ns   int64        `json:"p99_ns"`
	P999Ns  int64        `json:"p999_ns"`
	// PercentileBounds gives the real interval of each percentile bucket so a
	// reader cannot mistake a bucket bound for a measured value.
	PercentileBounds map[string]BucketRange `json:"percentile_bounds,omitempty"`
	Buckets          []BucketView           `json:"buckets,omitempty"`
}

func (h *Histogram) Snapshot() HistogramView {
	var v HistogramView
	v.Count = h.Total.Load()
	v.SumNs = h.Sum.Load()
	v.MinNs = h.Min.Load()
	v.MaxNs = h.Max.Load()
	if v.Count == 0 {
		return v
	}
	v.P50Ns = h.quantile(0.50)
	v.P95Ns = h.quantile(0.95)
	v.P99Ns = h.quantile(0.99)
	v.P999Ns = h.quantile(0.999)
	v.PercentileBounds = map[string]BucketRange{
		"p50":  h.quantileRange(0.50),
		"p95":  h.quantileRange(0.95),
		"p99":  h.quantileRange(0.99),
		"p999": h.quantileRange(0.999),
	}
	v.Buckets = make([]BucketView, len(h.bounds))
	for i := range h.bounds {
		v.Buckets[i] = BucketView{UpperNs: h.bounds[i], Count: h.counts[i].Load()}
	}
	return v
}

// HistogramState is the lossless, bounded representation used to carry
// latency observations across a process handoff. Buckets are preserved, so a
// merged histogram remains a real distribution rather than a set of guessed
// percentiles.
type HistogramState struct {
	Name   string  `json:"name"`
	Bounds []int64 `json:"bounds"`
	Counts []int64 `json:"counts"`
	Total  int64   `json:"total"`
	Sum    int64   `json:"sum"`
	Min    int64   `json:"min"`
	Max    int64   `json:"max"`
}

func (h *Histogram) State() HistogramState {
	st := HistogramState{
		Name:   h.name,
		Bounds: append([]int64(nil), h.bounds...),
		Counts: make([]int64, len(h.counts)),
		Total:  h.Total.Load(),
		Sum:    h.Sum.Load(),
		Min:    h.Min.Load(),
		Max:    h.Max.Load(),
	}
	for i := range h.counts {
		st.Counts[i] = h.counts[i].Load()
	}
	return st
}

// MergeState adds another process's observations. It refuses incompatible
// bucket layouts instead of silently producing a wrong percentile.
func (h *Histogram) MergeState(st HistogramState) error {
	if len(st.Bounds) != len(h.bounds) || len(st.Counts) != len(h.counts) {
		return fmt.Errorf("telemetry: histogram %q bucket layout mismatch", h.name)
	}
	for i := range h.bounds {
		if st.Bounds[i] != h.bounds[i] {
			return fmt.Errorf("telemetry: histogram %q bucket %d mismatch", h.name, i)
		}
	}
	if st.Total < 0 || st.Sum < 0 || st.Min < 0 || st.Max < 0 {
		return fmt.Errorf("telemetry: histogram %q has negative observations", h.name)
	}
	for i := range st.Counts {
		if st.Counts[i] < 0 {
			return fmt.Errorf("telemetry: histogram %q negative bucket", h.name)
		}
		h.counts[i].Add(st.Counts[i])
	}
	h.Total.Add(st.Total)
	h.Sum.Add(st.Sum)
	if st.Max > h.Max.Load() {
		h.Max.Store(st.Max)
	}
	if st.Min > 0 {
		m := h.Min.Load()
		if m == 0 || st.Min < m {
			h.Min.Store(st.Min)
		}
	}
	return nil
}

func (h *Histogram) quantile(q float64) int64 {
	i := h.quantileIndex(q)
	return h.bounds[i]
}

func (h *Histogram) quantileRange(q float64) BucketRange {
	i := h.quantileIndex(q)
	r := BucketRange{HighNs: h.bounds[i]}
	if i > 0 {
		r.LowNs = h.bounds[i-1]
	}
	return r
}

func (h *Histogram) quantileIndex(q float64) int {
	target := int64(math.Ceil(q * float64(h.Total.Load())))
	var sum int64
	for i := range h.counts {
		sum += h.counts[i].Load()
		if sum >= target {
			return i
		}
	}
	return len(h.bounds) - 1
}

// Counters is the server process's live operational state. All fields are
// updated with atomics, so /stats never blocks a reactor.
type Counters struct {
	Accepted      atomic.Int64
	Active        atomic.Int64
	Quiescing     atomic.Int64
	Closed        atomic.Int64
	MigratedOut   atomic.Int64
	AdoptedIn     atomic.Int64
	Requeues      atomic.Int64
	ProtocolErrors atomic.Int64
	DigestErrors  atomic.Int64
	ClientFrames  atomic.Int64
	ServerFrames  atomic.Int64
	AcksSent      atomic.Int64
	AcksReceived  atomic.Int64
	BytesIn       atomic.Int64
	BytesOut      atomic.Int64
	MissedSchedules atomic.Int64
	MetricsTransfers atomic.Int64
	CombinedWrites atomic.Int64
	ReadBudgetPauses atomic.Int64
	QueuedBytes   atomic.Int64
	MigrationBatches atomic.Int64
	MigrationConns atomic.Int64
	MigrationAborts atomic.Int64
	MigrationAmbiguous atomic.Int64
	MigrationRetries atomic.Int64
	MigrationBytes atomic.Int64
	ListenerTransfers atomic.Int64
	AcceptErrors  atomic.Int64
	Malformed     atomic.Int64

	// Why a session ended. Without these, a client-side reset cannot be
	// attributed to the peer, the server, or a protocol fault.
	ClosePeerEOF  atomic.Int64
	CloseReadErr  atomic.Int64
	CloseWriteErr atomic.Int64
	CloseProtocol atomic.Int64
	CloseDrain    atomic.Int64
	CloseShutdown atomic.Int64
	CloseAdopt    atomic.Int64
	CloseEpoll    atomic.Int64
	CloseOther    atomic.Int64
}

// CountClose records one session close under a reason category. Unknown kinds
// are counted as "other" rather than dropped.
func (c *Counters) CountClose(kind string) {
	switch kind {
	case "peer_eof":
		c.ClosePeerEOF.Add(1)
	case "read_error":
		c.CloseReadErr.Add(1)
	case "write_error":
		c.CloseWriteErr.Add(1)
	case "protocol":
		c.CloseProtocol.Add(1)
	case "drain":
		c.CloseDrain.Add(1)
	case "shutdown":
		c.CloseShutdown.Add(1)
	case "adopt":
		c.CloseAdopt.Add(1)
	case "epoll":
		c.CloseEpoll.Add(1)
	default:
		c.CloseOther.Add(1)
	}
}

func (c *Counters) Snapshot() map[string]int64 {
	return map[string]int64{
		"accepted":            c.Accepted.Load(),
		"active":              c.Active.Load(),
		"quiescing":           c.Quiescing.Load(),
		"closed":              c.Closed.Load(),
		"migrated_out":        c.MigratedOut.Load(),
		"adopted_in":          c.AdoptedIn.Load(),
		"requeues":            c.Requeues.Load(),
		"protocol_errors":     c.ProtocolErrors.Load(),
		"digest_errors":       c.DigestErrors.Load(),
		"client_frames":       c.ClientFrames.Load(),
		"server_frames":       c.ServerFrames.Load(),
		"acks_sent":           c.AcksSent.Load(),
		"acks_received":       c.AcksReceived.Load(),
		"bytes_in":            c.BytesIn.Load(),
		"bytes_out":           c.BytesOut.Load(),
		"missed_schedules":    c.MissedSchedules.Load(),
		"metrics_transfers": c.MetricsTransfers.Load(),
		"combined_writes":c.CombinedWrites.Load(),
		"read_budget_pauses":  c.ReadBudgetPauses.Load(),
		"queued_bytes":        c.QueuedBytes.Load(),
		"migration_batches":   c.MigrationBatches.Load(),
		"migration_conns":     c.MigrationConns.Load(),
		"migration_aborts":    c.MigrationAborts.Load(),
		"migration_ambiguous": c.MigrationAmbiguous.Load(),
		"migration_retries":   c.MigrationRetries.Load(),
		"migration_bytes":     c.MigrationBytes.Load(),
		"listener_transfers":  c.ListenerTransfers.Load(),
		"accept_errors":       c.AcceptErrors.Load(),
		"malformed":           c.Malformed.Load(),
		"closed_peer_eof":     c.ClosePeerEOF.Load(),
		"closed_read_error":   c.CloseReadErr.Load(),
		"closed_write_error":  c.CloseWriteErr.Load(),
		"closed_protocol":     c.CloseProtocol.Load(),
		"closed_drain":        c.CloseDrain.Load(),
		"closed_shutdown":     c.CloseShutdown.Load(),
		"closed_adopt":        c.CloseAdopt.Load(),
		"closed_epoll":        c.CloseEpoll.Load(),
		"closed_other":        c.CloseOther.Load(),
	}
}

// Owner identifies the process currently answering /stats.
type Owner struct {
	PID         int    `json:"pid"`
	Build       string `json:"build"`
	Incarnation uint32 `json:"incarnation"`
	StartedAt   string `json:"started_at"`
	Role        string `json:"role"`
	NextBinary  string `json:"next_binary,omitempty"`
}

type Runtime struct {
	Goroutines    int    `json:"goroutines"`
	Threads       int    `json:"threads"`
	RSSBytes      uint64 `json:"rss_bytes"`
	FDs           int    `json:"fds"`
	HeapBytes     uint64 `json:"heap_alloc_bytes"`
	HeapInuse     uint64 `json:"heap_inuse_bytes"`
	StackInuse    uint64 `json:"stack_inuse_bytes"`
	GCCount       uint32 `json:"gc_count"`
	GCPauseTotal  uint64 `json:"gc_pause_total_ns"`
	SchedP50Ns    int64  `json:"sched_p50_ns"`
	SchedP99Ns    int64  `json:"sched_p99_ns"`
	SchedP999Ns   int64  `json:"sched_p999_ns"`
	SchedMaxNs    int64  `json:"sched_max_ns"`
	SchedSamples  uint64 `json:"sched_samples"`
}

type SockStat struct {
	InUse int64 `json:"inuse"`
	Orphan int64 `json:"orphan"`
	TimeWait int64 `json:"time_wait"`
	Alloc int64 `json:"alloc"`
	MemBytes int64 `json:"mem_bytes"`
}

// Snapshot is the JSON structure served by the admin endpoint.
type Snapshot struct {
	Owner       Owner              `json:"owner"`
	Counters    map[string]int64   `json:"counters"`
	Handoff     HistogramView      `json:"handoff"`
	Batch       HistogramView      `json:"batch"`
	Runtime     Runtime            `json:"runtime"`
	KernelTCP   SockStat           `json:"kernel_tcp"`
	Reactors    []ReactorView      `json:"reactors"`
	Migration   MigrationView      `json:"migration"`
	Config      map[string]any     `json:"config"`
	Now         string             `json:"now"`
}

type ReactorView struct {
	ID      int   `json:"id"`
	Active  int64 `json:"active"`
	Quiesce int64 `json:"quiescing"`
	Ready   int   `json:"ready"`
	Timers  int   `json:"timers"`
}

type MigrationView struct {
	InProgress   bool   `json:"in_progress"`
	Phase        string `json:"phase"`
	TransferID   uint64 `json:"transfer_id"`
	LastError    string `json:"last_error,omitempty"`
	PeerPID      int    `json:"peer_pid,omitempty"`
	PeerBuild    string `json:"peer_build,omitempty"`
	PeerActive   int64  `json:"peer_active"`
	ListenerDone bool   `json:"listener_transferred"`
	StartedAt    string `json:"started_at,omitempty"`
	DurationNs   int64  `json:"duration_ns,omitempty"`
}

type Server struct {
	Owner    Owner
	Counters Counters
	Handoff  *Histogram
	Batch    *Histogram
	Config   map[string]any

	// Migration is overwritten by the coordinator with a consistent view.
	Migration atomic.Value // MigrationView

	Reactors func() []ReactorView
}

func (s *Server) SetMigration(v MigrationView) { s.Migration.Store(v) }

func (s *Server) Snapshot() Snapshot {
	out:=s.FastSnapshot()
	out.Reactors=s.reactorViews()
	return out
}

// FastSnapshot retains measured resource and correctness counters without
// synchronously scheduling a command on every data reactor.
func (s *Server) FastSnapshot() Snapshot {
	rt := readRuntime()
	return Snapshot{
		Owner:     s.Owner,
		Counters:  s.Counters.Snapshot(),
		Handoff:   s.Handoff.Snapshot(),
		Batch:     s.Batch.Snapshot(),
		Runtime:   rt,
		KernelTCP: readSockstat(),
		Migration: s.migrationView(),
		Config:    s.Config,
		Now:       time.Now().UTC().Format(time.RFC3339Nano),
	}
}

func (s *Server) reactorViews() []ReactorView {
	if s.Reactors == nil {
		return nil
	}
	return s.Reactors()
}

func (s *Server) migrationView() MigrationView {
	v, _ := s.Migration.Load().(MigrationView)
	return v
}

// RuntimeSnapshot exposes the same measured runtime state the server reports.
func RuntimeSnapshot() Runtime { return readRuntime() }

func readRuntime() Runtime {
	var rt runtime.MemStats
	runtime.ReadMemStats(&rt)
	var r Runtime
	r.Goroutines = runtime.NumGoroutine()
	r.Threads = readStatusInt("Threads")
	r.RSSBytes = readStatusBytes("VmRSS")
	r.HeapBytes = rt.HeapAlloc
	r.HeapInuse = rt.HeapInuse
	r.StackInuse = rt.StackInuse
	r.GCCount = rt.NumGC
	r.GCPauseTotal = rt.PauseTotalNs
	r.SchedP50Ns, r.SchedP99Ns, r.SchedP999Ns, r.SchedMaxNs, r.SchedSamples = schedLatency()
	r.FDs = openFDCount()
	return r
}

// schedLatency reads the runtime's own goroutine scheduling delay histogram.
// This separates scheduler starvation from network or server processing time.
func schedLatency() (p50, p99, p999, max int64, samples uint64) {
	var samplesArr [1]metrics.Sample
	samplesArr[0].Name = "/sched/latencies:seconds"
	metrics.Read(samplesArr[:])
	if samplesArr[0].Value.Kind() != metrics.KindFloat64Histogram {
		return 0, 0, 0, 0, 0
	}
	h := samplesArr[0].Value.Float64Histogram()
	total := uint64(0)
	for _, c := range h.Counts {
		total += c
	}
	if total == 0 {
		return 0, 0, 0, 0, 0
	}
	pct := func(q float64) int64 {
		target := uint64(math.Ceil(q * float64(total)))
		sum := uint64(0)
		for i, c := range h.Counts {
			sum += c
			if sum >= target {
				if i+1 < len(h.Buckets) {
					return int64(h.Buckets[i+1] * 1e9)
				}
				return int64(h.Buckets[len(h.Buckets)-1] * 1e9)
			}
		}
		return int64(h.Buckets[len(h.Buckets)-1] * 1e9)
	}
	last := h.Buckets[len(h.Buckets)-1]
	return pct(0.50), pct(0.99), pct(0.999), int64(last * 1e9), total
}

func readStatusInt(key string) int {
	b, err := os.ReadFile("/proc/self/status")
	if err != nil {
		return 0
	}
	for _, line := range strings.Split(string(b), "\n") {
		if strings.HasPrefix(line, key+":") {
			n, _ := strconv.Atoi(strings.TrimSpace(strings.TrimPrefix(line, key+":")))
			return n
		}
	}
	return 0
}

func readStatusBytes(key string) uint64 {
	b, err := os.ReadFile("/proc/self/status")
	if err != nil {
		return 0
	}
	for _, line := range strings.Split(string(b), "\n") {
		if strings.HasPrefix(line, key+":") {
			fields := strings.Fields(line)
			if len(fields) < 2 {
				return 0
			}
			n, _ := strconv.ParseUint(fields[1], 10, 64)
			return n * 1024
		}
	}
	return 0
}

// readSockstat reports kernel-wide TCP socket memory, not a per-process value.
// The admin output labels it explicitly so it is never mistaken for server RSS.
func readSockstat() SockStat {
	var s SockStat
	b, err := os.ReadFile("/proc/net/sockstat")
	if err != nil {
		return s
	}
	for _, line := range strings.Split(string(b), "\n") {
		if !strings.HasPrefix(line, "TCP:") {
			continue
		}
		f := strings.Fields(line)
		for i := 1; i+1 < len(f); i += 2 {
			v, _ := strconv.ParseInt(f[i+1], 10, 64)
			switch f[i] {
			case "inuse":
				s.InUse = v
			case "orphan":
				s.Orphan = v
			case "tw":
				s.TimeWait = v
			case "alloc":
				s.Alloc = v
			case "mem":
				s.MemBytes = v * 4096
			}
		}
	}
	return s
}

// WriteJSON writes an indented snapshot; used by the admin endpoint.
func (s *Server) Marshal() []byte {
	b, _ := json.Marshal(s.Snapshot())
	return b
}

// Linux procfs reports the open descriptor count as directory st_size on
// newer kernels. Older kernels report zero, so enumerate in bounded chunks
// instead of allocating a name for every descriptor at once. Neither path
// substitutes session counts for real descriptor counts.
func openFDCount() int {
	if fi,err:=os.Stat("/proc/self/fd");err==nil && fi.Size()>0{
		return int(fi.Size())
	}
	f,err:=os.Open("/proc/self/fd")
	if err!=nil{return -1}
	defer f.Close()
	total:=0
	for{
		names,err:=f.Readdirnames(256)
		total+=len(names)
		if err!=nil{
			if err!=io.EOF{return -1}
			break
		}
	}
	// Enumeration includes its own temporary descriptor.
	return max(0,total-1)
}
