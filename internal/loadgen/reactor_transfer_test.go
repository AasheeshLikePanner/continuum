package loadgen

import (
	"fmt"
	"os"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/aasheesh/continuum/internal/protocol"
	"github.com/aasheesh/continuum/internal/reactor"
	"github.com/aasheesh/continuum/internal/session"
	"github.com/aasheesh/continuum/internal/telemetry"
	"golang.org/x/sys/unix"
)

// This exercises both real TCP data paths, not SCM_RIGHTS or a process upgrade.
// It is intentionally opt-in and never produces a benchmark acceptance report.
func TestLoopbackReactorTransfers(t *testing.T) {
	value := os.Getenv("CONTINUUM_LOOPBACK_TEST_CONNECTIONS")
	if value == "" {
		t.Skip("set CONTINUUM_LOOPBACK_TEST_CONNECTIONS=1..6000")
	}
	n, err := strconv.Atoi(value)
	if err != nil || n < 1 || n > 6000 {
		t.Fatal("expected 1..6000 connections")
	}
	var limits unix.Rlimit
	if err := unix.Getrlimit(unix.RLIMIT_NOFILE, &limits); err != nil || limits.Cur < uint64(2*n+512) {
		t.Fatalf("not enough descriptors for both ends of %d sockets: %v", n, err)
	}
	const hops = 10
	stats := &telemetry.Server{Handoff: telemetry.NewHistogram("handoff"), Batch: telemetry.NewHistogram("batch")}
	newOwner := func(id int) *reactor.Reactor {
		r, err := reactor.New(reactor.Config{ID: id, PID: uint32(os.Getpid()), Build: "same-process", Incarnation: uint32(id + 1), PayloadBytes: 128, IntervalNanos: int64(time.Second), DeferTraffic: true}, stats)
		if err != nil {
			t.Fatal(err)
		}
		if err = r.Start(); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() {
			if err := r.Stop(); err != nil {
				t.Error(err)
			}
		})
		return r
	}
	src, dst := newOwner(0), newOwner(1)
	fd, err := reactor.ListenTCP("127.0.0.1:0", 8192)
	if err != nil {
		t.Fatal(err)
	}
	addr, err := unix.Getsockname(fd)
	if err != nil {
		unix.Close(fd)
		t.Fatal(err)
	}
	a, err := reactor.NewAcceptor(fd, []*reactor.Reactor{src}, stats, 8192, 0, 0)
	if err != nil {
		unix.Close(fd)
		t.Fatal(err)
	}
	a.Start()
	defer a.Stop()
	start := make(chan struct{})
	d := &driver{
		cfg: Config{Epoll: true, Addr: fmt.Sprintf("127.0.0.1:%d", addr.(*unix.SockaddrInet4).Port), Conns: n, ConnectRate: 4000, Payload: 128, Rate: 1},
		m:   newMetrics(), startTraffic: start, stopSend: make(chan struct{}), stopOnce: new(sync.Once), closing: new(atomic.Bool), stopRequested: new(atomic.Bool), abortCh: make(chan struct{}),
	}
	d.cfg.defaults()
	clients := make([]*client, n)
	defer func() {
		for _, c := range clients {
			if c != nil && c.ep != nil {
				c.ep.close()
			}
		}
	}()
	if err = d.establish(clients); err != nil {
		t.Fatal(err)
	}
	if src.Barrier() != int64(n) {
		t.Fatal("server did not own all established TCP connections")
	}
	end := make(chan error, 1)
	go func() { end <- d.runEpoll(clients); close(end) }()
	defer func() { close(d.abortCh); <-end }()
	if err = src.ArmTraffic(); err != nil {
		t.Fatal(err)
	}
	if err = dst.ArmTraffic(); err != nil {
		t.Fatal(err)
	}
	close(start)
	time.Sleep(1100 * time.Millisecond)
	for i := 1; i <= hops; i++ {
		for moved := 0; moved < n; {
			batch, _, err := src.Quiesce(64, 128<<10)
			if err != nil || len(batch) == 0 {
				t.Fatalf("hop %d: quiesced %d after %d: %v", i, len(batch), moved, err)
			}
			target := make([]reactor.Adopted, len(batch))
			for j, x := range batch {
				state, err := session.Decode(x.Snapshot, protocol.MaxFrame, 64<<10, protocol.Version)
				if err != nil {
					for k := range batch {
						batch[k].Close()
					}
					t.Fatal(err)
				}
				target[j] = reactor.Adopted{FD: x.FD, State: state}
			}
			if err := dst.Adopt(target); err != nil {
				for k := range target {
					target[k].Close()
				}
				t.Fatal(err)
			}
			moved += len(batch)
		}
		if src.Barrier() != 0 || dst.Barrier() != int64(n) {
			t.Fatal("incorrect ownership after handoff")
		}
		src, dst = dst, src
		deadline := time.Now().Add(5 * time.Second)
		for d.m.MigratedMarkers.Load() < int64(i*n) && time.Now().Before(deadline) {
			time.Sleep(time.Millisecond)
		}
		if d.m.MigratedMarkers.Load() != int64(i*n) {
			t.Fatalf("hop %d: %d migration markers, want %d", i, d.m.MigratedMarkers.Load(), i*n)
		}
		time.Sleep(250 * time.Millisecond)
	}
	d.requestStop()
	deadline := time.Now().Add(10 * time.Second)
	for d.drainState.Load() != 1 && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	if d.drainState.Load() != 1 {
		t.Fatal("outstanding client DATA before drain")
	}
	src.Drain()
	select {
	case err := <-end:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("drain timeout")
	}
	deadline = time.Now().Add(5 * time.Second)
	for src.Active() != 0 && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	if src.Barrier() != 0 || dst.Barrier() != 0 || stats.Counters.CloseDrain.Load() != int64(n) {
		t.Fatalf("incomplete server drain: %v", stats.Counters.Snapshot())
	}
	if stats.Counters.ClientFrames.Load() != d.m.ClientSent.Load() || stats.Counters.ServerFrames.Load() != d.m.ServerFrames.Load() {
		t.Fatalf("server and client frame totals differ: %v", stats.Counters.Snapshot())
	}
	res := d.result(clients, "in-process reactor transfers only")
	t.Logf("live=%d reactor_hops=%d markers=%d sent=%d acked=%d received=%d clean=%d violations=%d pending=%d missed_client=%d missed_server=%d ACK_p99_bucket=%v", n, hops, d.m.MigratedMarkers.Load(), d.m.ClientSent.Load(), d.m.ClientFramesAcked.Load(), d.m.ServerFrames.Load(), res.CleanEnds, res.Violations, res.AckPending, d.m.MissedSchedules.Load(), stats.Counters.MissedSchedules.Load(), time.Duration(res.AckLatency.P99Ns))
	if res.AckLatency.P99Ns <= 0 || res.AckLatency.P99Ns >= int64(100*time.Millisecond) {
		t.Log("diagnostic ACK p99 outside the benchmark target (<100ms)")
	}
	if res.Violations != 0 || res.CleanEnds != int64(n) || res.AckPending != 0 || d.m.MissedSchedules.Load() != 0 || stats.Counters.MissedSchedules.Load() != 0 || stats.Counters.ProtocolErrors.Load() != 0 {
		t.Fatalf("verification failed: %+v, %v", res.Counters, res.Errors)
	}
	for _, c := range clients {
		if c.migrations != hops || c.sent == 0 || c.expectedServer == 0 || c.ep.fd >= 0 {
			t.Fatalf("incomplete client %d", c.idx)
		}
	}
}
