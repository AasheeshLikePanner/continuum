// Command bench runs the canonical Continuum benchmark as real processes.
//
// It starts a continuum owner, a strict load generator, schedules live upgrades
// while the load generator keeps its original sockets, samples independent
// end-to-end counters from the load generator, and writes a report with an
// explicit pass/fail gate for every requirement. It never substitutes a shorter
// duration or lower connection count; all numbers in the report came from the
// run that produced it.
package main

import (
	"bytes"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"math"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/aasheesh/continuum/internal/loadgen"
	"github.com/aasheesh/continuum/internal/telemetry"
)

type serverStats struct {
	Owner struct {
		PID         int    `json:"pid"`
		Build       string `json:"build"`
		Incarnation uint32 `json:"incarnation"`
		Role        string `json:"role"`
	} `json:"owner"`
	Counters      map[string]int64         `json:"counters"`
	Handoff       telemetry.HistogramView  `json:"handoff"`
	Batch         telemetry.HistogramView  `json:"batch"`
	Runtime       telemetry.Runtime        `json:"runtime"`
	Migration     telemetry.MigrationView  `json:"migration"`
	UpgradeActive bool                     `json:"upgrade_active"`
	Degraded      bool                     `json:"degraded"`
	Draining      bool                     `json:"draining"`
	UpgradeError  string                   `json:"upgrade_error,omitempty"`
	Now           string                   `json:"now"`
}

type pong struct {
	Build string `json:"build"`
	Established int64 `json:"established"`
	Sent        int64 `json:"sent"`
	Acked       int64 `json:"acked"`
	Received    int64 `json:"received"`
	Finished    int64 `json:"finished"`
	Clean       int64 `json:"clean"`
	Violations  int64 `json:"violations"`
}

type sample struct {
	T        time.Time `json:"t"`
	OwnerPID int       `json:"owner_pid"`
	Phase    string    `json:"migration_phase"`
	Active   int64     `json:"active"`
	Sent     int64     `json:"sent"`
	Acked    int64     `json:"acked"`
	Received int64     `json:"received"`
	RSS      uint64    `json:"rss_bytes"`
	FDs      int       `json:"fds"`
}

type interval struct {
	Start    time.Time
	End      time.Time
	Acked    int64
	Received int64
	Mid      time.Time
}

type upgradeRecord struct {
	Index       int       `json:"index"`
	FromPID     int       `json:"from_pid"`
	ToPID       int       `json:"to_pid"`
	RequestedAt time.Time `json:"requested_at"`
	CompletedAt time.Time `json:"completed_at"`
	ObservedMs  float64   `json:"observed_handoff_ms"`
	HandoffP99  int64     `json:"handoff_p99_ns"`
	HandoffCount int64 `json:"handoff_count"`
	HandoffMax  int64     `json:"handoff_max_ns"`
	WindowStart time.Time `json:"window_start"`
	WindowEnd   time.Time `json:"window_end"`
	WindowRate  float64   `json:"window_combined_msgs_per_s"`
	Retention   float64   `json:"retention_pct"`
	Error       string    `json:"error,omitempty"`
	OldPIDState string    `json:"old_pid_state"`
}

type gate struct {
	Name     string `json:"name"`
	Target   string `json:"target"`
	Observed string `json:"observed"`
	Pass     bool   `json:"pass"`
}

type summary struct {
	MeasurementSeconds float64       `json:"measurement_seconds"`
	SampleCoverageSeconds float64    `json:"sample_coverage_seconds"`
	ClientSentRate float64           `json:"client_sent_msgs_per_s"`
	UpgradesCompleted  int           `json:"upgrades_completed"`
	SteadyCombinedRate float64       `json:"steady_combined_msgs_per_s"`
	ClientRate         float64       `json:"client_acked_msgs_per_s"`
	ServerRate         float64       `json:"server_received_msgs_per_s"`
	MinRetention       float64       `json:"min_retention_pct"`
	AvgRetention       float64       `json:"avg_retention_pct"`
	MaxRSSBytes        uint64        `json:"max_server_rss_bytes"`
	BaselineFDs        int           `json:"baseline_server_fds"`
	MaxFDs             int           `json:"max_server_fds"`
	FinalFDs           int           `json:"final_server_fds"`
	MaxGoroutines      int           `json:"max_server_goroutines"`
	OldPIDsAlive       []int         `json:"old_pids_alive"`
	OldPIDsZombie      []int         `json:"old_pids_zombie"`
	Gates              []gate        `json:"gates"`
	AllPass            bool          `json:"all_pass"`
	Notes              []string      `json:"notes,omitempty"`
}

type report struct {
	Config      map[string]any    `json:"config"`
	StartedAt   time.Time         `json:"started_at"`
	EndedAt     time.Time         `json:"ended_at"`
	ServerBin   string            `json:"server_bin"`
	LoadgenBin  string            `json:"loadgen_bin"`
	Upgrades    []upgradeRecord   `json:"upgrades"`
	Samples     []sample          `json:"samples"`
	Summary     summary           `json:"summary"`
	FinalServer serverStats       `json:"final_server"`
	FinalLoad   loadgen.Result    `json:"final_loadgen"`
}

type bench struct {
	cfg struct {
		conns        int
		rate         float64
		payload      int
		duration     time.Duration
		warmup       time.Duration
		upgrades     int
		connectRate  int
		listen       string
		admin        string
		lgAdmin      string
		serverBin    string
		loadgenBin   string
		serverCPUs   string
		loadgenCPUs  string
		serverProcs int
		loadgenProcs int
		shards       int
		outDir       string
		tag          string
		reactors     int
		interval     time.Duration
		requestTO    time.Duration
		deferTraffic bool
		loadgenEpoll bool
		remoteInventory string
		windowProgress bool
		requireMillion bool
	}

	outDir string
	serverLog   *os.File
	loadgenLogs []*os.File
	serverCmd   *exec.Cmd
	loadgenCmds []*exec.Cmd
	loadgenDone []chan error

	lgURLs    []string // http://127.0.0.1:9101, ... one per shard
	serverURL string   // http://127.0.0.1:9001

	mu       sync.Mutex
	samples  []sample
	upgrades []upgradeRecord
	upgradeRunning atomic.Bool
	drainError string
	sourceIPs [][]string
	remote []remoteShard
	remoteBuilds []string
	remoteResults []*os.File
	serverDone chan error
}

func main() {
	b := &bench{}
	flag.IntVar(&b.cfg.conns, "conns", 100000, "simultaneous TCP connections")
	flag.Float64Var(&b.cfg.rate, "rate", 1, "client messages per connection per second")
	flag.IntVar(&b.cfg.payload, "payload", 128, "DATA payload bytes")
	flag.DurationVar(&b.cfg.duration, "duration", 5*time.Minute, "measured duration after warmup")
	flag.DurationVar(&b.cfg.warmup, "warmup", 20*time.Second, "warmup before the measured window")
	flag.IntVar(&b.cfg.upgrades, "upgrades", 10, "number of live process upgrades")
	flag.IntVar(&b.cfg.connectRate, "connect-rate", 2000, "connections established per second")
	flag.StringVar(&b.cfg.listen, "listen", "127.0.0.1:9000", "server listen address")
	flag.StringVar(&b.cfg.admin, "admin", "127.0.0.1:9001", "server admin address")
	flag.StringVar(&b.cfg.lgAdmin, "loadgen-admin", "127.0.0.1:9101", "load generator admin address")
	flag.StringVar(&b.cfg.serverBin, "server-bin", "/work/bin/continuum", "continuum binary")
	flag.StringVar(&b.cfg.loadgenBin, "loadgen-bin", "/work/bin/loadgen", "loadgen binary")
	flag.StringVar(&b.cfg.serverCPUs, "server-cpus", "", "taskset CPU list for the server, e.g. 0-2")
	flag.StringVar(&b.cfg.loadgenCPUs, "loadgen-cpus", "", "taskset CPU list for the load generator, e.g. 3-5")
	flag.IntVar(&b.cfg.shards, "loadgen-shards", 1, "number of independent load generator processes")
	flag.StringVar(&b.cfg.outDir, "out", "/tmp/ct", "artifact directory")
	flag.StringVar(&b.cfg.tag, "tag", "canonical", "artifact name prefix")
	flag.IntVar(&b.cfg.reactors, "reactors", 4, "server epoll reactors")
	flag.DurationVar(&b.cfg.interval, "interval", time.Second, "server DATA interval per connection")
	flag.DurationVar(&b.cfg.requestTO, "request-timeout", 5*time.Second, "admin HTTP timeout")
	flag.BoolVar(&b.cfg.deferTraffic, "defer-traffic", false, "arm both traffic directions after every connection is established")
	flag.IntVar(&b.cfg.serverProcs,"server-procs",0,"GOMAXPROCS for owner and successors; zero inherits environment")
	flag.IntVar(&b.cfg.loadgenProcs,"loadgen-procs",0,"GOMAXPROCS per independent loadgen; zero inherits environment")
	flag.BoolVar(&b.cfg.loadgenEpoll,"loadgen-epoll",false,"use independent epoll verifier instead of per-connection goroutines")
	flag.StringVar(&b.cfg.remoteInventory,"remote-loadgens","","JSON inventory of SSH load-generator hosts (single local server)")
	flag.BoolVar(&b.cfg.windowProgress,"window-progress",false,"measure each connection inside a fixed verifier-local window")
	flag.BoolVar(&b.cfg.requireMillion,"require-million",false,"require exact canonical million-connection configuration and per-stream window gates")
	flag.Parse()

	b.outDir = b.cfg.outDir
	b.serverURL = "http://" + b.cfg.admin
	if b.cfg.loadgenEpoll && !b.cfg.deferTraffic {fatalf("epoll verifier requires -defer-traffic")}
	if b.cfg.conns <= 0 || b.cfg.upgrades < 0 || b.cfg.duration < 10*time.Second {
		fatalf("invalid benchmark configuration")
	}
	if b.cfg.remoteInventory != "" {
		if err := b.configureRemote(); err != nil { fatalf("remote inventory: %v", err) }
	}
	if b.cfg.requireMillion {
		if b.cfg.conns!=1000000||b.cfg.rate!=1||b.cfg.interval!=time.Second||b.cfg.payload!=128||b.cfg.duration!=5*time.Minute||b.cfg.upgrades!=10||len(b.remote)==0||!b.cfg.deferTraffic||!b.cfg.loadgenEpoll{fatalf("million acceptance requires 1M sockets, rate 1 each way, payload 128, 300s, 10 upgrades, and independent verifiers")}
		b.cfg.windowProgress=true
		if err:=checkMillionGuard();err!=nil{fatalf("million guard: %v",err)}
	}
	if b.cfg.shards < 1 {
		b.cfg.shards = 1
	}
	if b.cfg.shards > b.cfg.conns {
		b.cfg.shards = b.cfg.conns
	}
	for i := 0; i < b.cfg.shards; i++ {
		addr, err := shardAddr(b.cfg.lgAdmin, i)
		if err != nil {
			fatalf("loadgen admin address: %v", err)
		}
		b.lgURLs = append(b.lgURLs, "http://"+addr)
	}
	if err := b.run(); err != nil {
		fatalf("%v", err)
	}
}

func fatalf(format string, args ...any) {
	fmt.Fprintf(os.Stderr, "bench: "+format+"\n", args...)
	os.Exit(1)
}

func (b *bench) run() error {
	if err := os.MkdirAll(b.outDir, 0o755); err != nil {
		return err
	}
	if b.cfg.tag == "" {
		b.cfg.tag = "canonical"
	}
	if err := b.prepare(); err != nil {
		return err
	}
	defer b.stopServer()
	defer b.stopLoadgen()

	// Refuse to benchmark an unrelated process already on the admin port.
	if _, err := b.stats(); err == nil {
		return fmt.Errorf("admin %s already answers /stats; stop the existing server first", b.cfg.admin)
	}

	started := time.Now()
	if err := b.startServer(); err != nil {
		return err
	}
	fmt.Printf("bench: server ready pid=%d\n", b.serverPID())
	if err := b.startLoadgen(); err != nil {
		return err
	}
	fmt.Println("bench: establishing connections...")
	lastEstablishLog := time.Time{}
	deadline := time.Now().Add(4 * time.Minute)
	for {
		p, err := b.ping()
		if time.Since(lastEstablishLog) >= 5*time.Second {
			fmt.Printf("bench: establishment %d/%d sent=%d received=%d violations=%d err=%v\n", p.Established, b.cfg.conns, p.Sent, p.Received, p.Violations, err)
			lastEstablishLog = time.Now()
		}
		if err == nil && p.Violations > 0 {
			return fmt.Errorf("establishment has %d verification violations", p.Violations)
		}
		if err == nil && p.Established == int64(b.cfg.conns) {
			break
		}
		if time.Now().After(deadline) {
			return fmt.Errorf("establishment timed out (last ping %+v err=%v)", p, err)
		}
		time.Sleep(time.Second)
	}
	fmt.Printf("bench: established %d connections; warmup %s\n", b.cfg.conns, b.cfg.warmup)
	if b.cfg.deferTraffic {
		if err := postEmpty(b.serverURL+"/arm-traffic", 15*time.Second); err != nil { return fmt.Errorf("arm server: %w",err) }
		if err:=b.postShards("/arm-traffic",15*time.Second);err!=nil{return fmt.Errorf("arm loadgen: %w",err)}
		fmt.Println("bench: both directions armed")
	}
	time.Sleep(b.cfg.warmup)
	if b.cfg.windowProgress {
		if err:=b.postShards("/measure-window?duration_ns="+strconv.FormatInt(int64(b.cfg.duration),10),b.cfg.requestTO);err!=nil{return fmt.Errorf("arm fixed measurement window: %w",err)}
	}

	initial, err := b.ping()
	if err != nil { return fmt.Errorf("initial window sample: %w", err) }
	measureStart := time.Now()
	b.samples = append(b.samples, sample{T: measureStart, Sent: initial.Sent, Acked: initial.Acked, Received: initial.Received})
	measureEnd := measureStart.Add(b.cfg.duration)
	upgradeStart := measureStart.Add(10 * time.Second)
	gap := (b.cfg.duration - 10*time.Second - 30*time.Second) / time.Duration(maxInt(1, b.cfg.upgrades))
	if b.cfg.upgrades == 0 {
		gap = 0
	}
	if gap < 3*time.Second {
		gap = 3 * time.Second
	}
	fmt.Printf("bench: measured window %.1fs, %d upgrades every %s from %s\n",
		b.cfg.duration.Seconds(), b.cfg.upgrades, gap, upgradeStart.Format("15:04:05"))

	var wg sync.WaitGroup
	var nextUpgrade time.Time
	upgradesStarted := 0
	if b.cfg.upgrades > 0 {
		nextUpgrade = upgradeStart
	}

	ticker := time.NewTicker(500 * time.Millisecond)
	defer ticker.Stop()
	statsTick := time.Now()
	for {
		now := time.Now()
		if now.After(measureEnd) {
			break
		}
		if p, err := b.ping(); err == nil {
			b.mu.Lock()
			b.samples = append(b.samples, sample{
				T: time.Now(), Sent: p.Sent, Acked: p.Acked, Received: p.Received,
			})
			b.mu.Unlock()
		}
		if now.Sub(statsTick) >= 2*time.Second {
			statsTick = now
			if st, err := b.stats(); err == nil {
				b.mu.Lock()
				if n := len(b.samples); n > 0 {
					b.samples[n-1].OwnerPID = st.Owner.PID
					b.samples[n-1].Phase = st.Migration.Phase
					b.samples[n-1].Active = st.Counters["active"]
					b.samples[n-1].RSS = st.Runtime.RSSBytes
					b.samples[n-1].FDs = st.Runtime.FDs
				}
				b.mu.Unlock()
			}
		}
		if b.cfg.upgrades > 0 && upgradesStarted < b.cfg.upgrades && !nextUpgrade.IsZero() && !now.Before(nextUpgrade) && !b.upgradeRunning.Load() {
			upgradesStarted++
			nextUpgrade = nextUpgrade.Add(gap)
			b.upgradeRunning.Store(true)
			wg.Add(1)
			go func() {
				defer wg.Done()
				b.doUpgrade()
				b.upgradeRunning.Store(false)
			}()
		}
		time.Sleep(500 * time.Millisecond)
	}

	// Close the measurement window before waiting for the last upgrade or
	// draining. Neither late migration completion nor drain can inflate it.
	finalWindow, windowErr := b.ping()
	windowEnd := time.Now()
	if windowErr == nil {
		b.mu.Lock()
		b.samples = append(b.samples, sample{T: windowEnd, Sent: finalWindow.Sent, Acked: finalWindow.Acked, Received: finalWindow.Received})
		b.mu.Unlock()
	}
	measureElapsed := windowEnd.Sub(measureStart)
	wg.Wait()
	if windowErr != nil { fmt.Fprintf(os.Stderr, "bench: final window sample failed: %v\n", windowErr) }
	fmt.Println("bench: measured window complete; stopping load generator")
	if err := b.requestStopLoadgen(); err != nil {
		b.drainError = err.Error()
		fmt.Fprintf(os.Stderr, "bench: stop loadgen: %v\n", err)
		for _, u := range b.lgURLs { _ = postEmpty(u+"/abort", time.Second) }
	}
	stopDeadline := time.Now().Add(4 * time.Minute)
	for i := range b.loadgenDone {
		select {
		case err := <-b.loadgenDone[i]:
			if err != nil {
				b.drainError += fmt.Sprintf(" shard %d: %v",i,err)
				fmt.Fprintf(os.Stderr, "bench: loadgen shard %d exit: %v\n", i, err)
			}
		case <-time.After(time.Until(stopDeadline)):
			return errors.New("loadgen did not exit after stop request")
		}
	}
	// Wait for the server to reach zero active sessions and release fds.
	var finalServer serverStats
	var finalErr error
	fdDeadline := time.Now().Add(60 * time.Second)
	for time.Now().Before(fdDeadline) {
		finalServer, finalErr = b.stats()
		if finalErr == nil && finalServer.Counters["active"] == 0 && finalServer.Runtime.FDs < 200 {
			break
		}
		time.Sleep(500 * time.Millisecond)
	}
	if finalErr != nil {
		return finalErr
	}
	var parts []loadgen.Result
	for i := 0; i < b.cfg.shards; i++ {
		lgPath := b.loadgenJSONPath(i)
		lgBytes, err := os.ReadFile(lgPath)
		if err != nil {
			return fmt.Errorf("read loadgen result %d: %w", i, err)
		}
		var part loadgen.Result
		if err := json.Unmarshal(lgBytes, &part); err != nil {
			return fmt.Errorf("decode loadgen result %d: %w", i, err)
		}
		if len(b.remote)>0 && (part.Config.Build!=b.remoteBuilds[i] || part.Config.Conns!=splitConns(b.cfg.conns,b.cfg.shards)[i]) { return fmt.Errorf("shard %d result identity or configuration mismatch",i) }
		parts = append(parts, part)
	}
	finalLoad, err := mergeLoadgenResults(parts)
	if err != nil {
		return err
	}

	rep := b.buildReport(started, measureStart, measureElapsed, finalServer, finalLoad)
	b.mu.Lock()
	rep.Upgrades = append([]upgradeRecord(nil), b.upgrades...)
	rep.Samples = append([]sample(nil), b.samples...)
	b.mu.Unlock()
	b.computeRetention(rep)
	b.evaluate(rep)

	outPath := filepath.Join(b.outDir, b.cfg.tag+"-report.json")
	buf, _ := json.MarshalIndent(rep, "", "  ")
	if err := os.WriteFile(outPath, append(buf, '\n'), 0o644); err != nil {
		return err
	}

	fmt.Printf("\n=== Continuum benchmark summary ===\n")
	fmt.Printf("connections=%d measured=%.1fs upgrades=%d\n", b.cfg.conns, measureElapsed.Seconds(), len(rep.Upgrades))
	fmt.Printf("steady combined=%.0f msgs/s  client acked=%.0f/s  server received=%.0f/s\n",
		rep.Summary.SteadyCombinedRate, rep.Summary.ClientRate, rep.Summary.ServerRate)
	fmt.Printf("retention min=%.1f%% avg=%.1f%%  max RSS=%.1f MiB  fds base/max/final=%d/%d/%d\n",
		rep.Summary.MinRetention, rep.Summary.AvgRetention, float64(rep.Summary.MaxRSSBytes)/(1<<20),
		rep.Summary.BaselineFDs, rep.Summary.MaxFDs, rep.Summary.FinalFDs)
	// Percentiles are histogram bucket bounds. Print the real interval next to
	// the bound so a bucket cannot be read as an exact measurement.
	rng := func(h telemetry.HistogramView, key string) string {
		r, ok := h.PercentileBounds[key]
		if !ok {
			return ""
		}
		return fmt.Sprintf("(bucket %.1f-%.1fms)", float64(r.LowNs)/1e6, float64(r.HighNs)/1e6)
	}
	fmt.Printf("handoff p99=%.1fms%s max=%.1fms  ack p99=%.1fms%s  violations=%d clean=%d/%d\n",
		float64(finalServer.Handoff.P99Ns)/1e6, rng(finalServer.Handoff, "p99"), float64(finalServer.Handoff.MaxNs)/1e6,
		float64(finalLoad.AckLatency.P99Ns)/1e6, rng(finalLoad.AckLatency, "p99"),
		finalLoad.Violations, finalLoad.CleanEnds, finalLoad.Established)
	allPass := true
	for _, g := range rep.Summary.Gates {
		status := "PASS"
		if !g.Pass {
			status = "FAIL"
			allPass = false
		}
		fmt.Printf("  [%s] %-32s target=%s observed=%s\n", status, g.Name, g.Target, g.Observed)
	}
	fmt.Printf("report: %s\n", outPath)
	if !allPass {
		return errors.New("one or more benchmark gates failed")
	}
	return nil
}

func (b *bench) prepare() error {
	var err error
	b.serverLog, err = os.Create(filepath.Join(b.outDir, b.cfg.tag+"-server.log"))
	if err != nil {
		return err
	}
	b.loadgenLogs = make([]*os.File, b.cfg.shards)
	b.loadgenDone = make([]chan error, b.cfg.shards)
	for i := 0; i < b.cfg.shards; i++ {
		name := b.cfg.tag + "-loadgen.log"
		if b.cfg.shards > 1 {
			name = fmt.Sprintf("%s-loadgen-%d.log", b.cfg.tag, i)
		}
		f, err := os.Create(filepath.Join(b.outDir, name))
		if err != nil {
			return err
		}
		b.loadgenLogs[i] = f
		b.loadgenDone[i] = make(chan error, 1)
	}
	return nil
}

func (b *bench) startServer() error {
	args := []string{
		"--listen", b.cfg.listen,
		"--admin", b.cfg.admin,
		"--reactors", strconv.Itoa(b.cfg.reactors),
		"--interval", b.cfg.interval.String(),
		"--payload", strconv.Itoa(b.cfg.payload),
		"--next-binary", b.cfg.serverBin,
	}
	cmd, err := commandWithCPUs(b.cfg.serverCPUs, b.cfg.serverBin, args...)
	if err != nil {
		return err
	}
	cmd.Env = os.Environ()
	if b.cfg.serverProcs > 0 { cmd.Env = append(cmd.Env, "GOMAXPROCS="+strconv.Itoa(b.cfg.serverProcs)) }
	if b.cfg.deferTraffic { cmd.Env = append(cmd.Env, "CONTINUUM_DEFER_TRAFFIC=1") }
	cmd.Stdout = b.serverLog
	cmd.Stderr = b.serverLog
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	if err := cmd.Start(); err != nil {
		return fmt.Errorf("start server: %w", err)
	}
	b.serverCmd = cmd
	b.serverDone = make(chan error,1)
	go func(){ b.serverDone <- cmd.Wait() }()
	deadline := time.Now().Add(30 * time.Second)
	for time.Now().Before(deadline) {
		if st, err := b.stats(); err == nil && st.Owner.PID == cmd.Process.Pid {
			return nil
		}
		select { case err := <-b.serverDone: return fmt.Errorf("server exited at startup: %v",err); default: }
		time.Sleep(200 * time.Millisecond)
	}
	return errors.New("server did not become healthy")
}

func (b *bench) startLoadgen() error {
	conns := splitConns(b.cfg.conns, b.cfg.shards)
	var plan [][]string
	var err error
	if len(b.remote)>0 { for _, r := range b.remote { plan=append(plan,r.SourceIPs) } } else { plan,err=loopbackSourcePlan(b.cfg.listen,conns) }
	if err!=nil{return err}
	b.sourceIPs=plan
	fmt.Printf("bench: disjoint source IP plan: %v\n",plan)
	for i := 0; i < b.cfg.shards; i++ {
		addr, err := shardAddr(b.cfg.lgAdmin, i)
		if err != nil {
			return err
		}
		lgURL := "http://" + addr
		// Refuse to start on top of a previous load generator.
		if err := getJSON(lgURL+"/ping", &pong{}, 500*time.Millisecond); err == nil {
			return fmt.Errorf("loadgen admin %s already answers /ping; stop the existing load generator first", addr)
		}
		jsonPath := b.loadgenJSONPath(i)
		args := []string{
			"--conns", strconv.Itoa(conns[i]),
			"--rate", strconv.FormatFloat(b.cfg.rate, 'f', -1, 64),
			"--payload", strconv.Itoa(b.cfg.payload),
			"--connect-rate", strconv.Itoa(b.cfg.connectRate),
			"--addr", b.cfg.listen,
			"--admin", addr,
			"--server-admin", b.serverURL,
			"--source-ips", strings.Join(plan[i],","),
			"--json", jsonPath,
		}
		if len(b.remote)>0 {
			if err:=b.startRemote(i,addr,conns[i]);err!=nil{return err}
			continue
		}
		cmd, err := commandWithCPUs(b.cfg.loadgenCPUs, b.cfg.loadgenBin, args...)
		if err != nil {
			return err
		}
		cmd.Env = append(os.Environ(),"CONTINUUM_COORDINATED_DRAIN=1")
		if b.cfg.loadgenEpoll {cmd.Env=append(cmd.Env,"CONTINUUM_LOADGEN_EPOLL=1")}
		if b.cfg.loadgenProcs > 0 { cmd.Env = append(cmd.Env, "GOMAXPROCS="+strconv.Itoa(b.cfg.loadgenProcs)) }
		if b.cfg.deferTraffic { cmd.Env = append(cmd.Env, "CONTINUUM_DEFER_TRAFFIC=1") }
		cmd.Stdout = b.loadgenLogs[i]
		cmd.Stderr = b.loadgenLogs[i]
		if err := cmd.Start(); err != nil {
			return fmt.Errorf("start loadgen shard %d: %w", i, err)
		}
		b.loadgenCmds = append(b.loadgenCmds, cmd)
		go func(c *exec.Cmd, done chan error) { done <- c.Wait() }(cmd, b.loadgenDone[i])
	}
	deadline := time.Now().Add(30 * time.Second)
	var lastErr error
	for time.Now().Before(deadline) {
		for i,ch:=range b.loadgenDone {
			select {
			case err:=<-ch: return fmt.Errorf("loadgen shard %d exited before readiness: %v; inspect shard log",i,err)
			default:
			}
		}
		if _, err := b.ping(); err == nil {
			return nil
		} else {lastErr=err}
		time.Sleep(200 * time.Millisecond)
	}
	return fmt.Errorf("loadgen admin did not become healthy: %w",lastErr)
}

// shardAddr offsets the loadgen admin port so every shard has its own
// endpoint. It fails rather than guess when the port is not numeric.
func shardAddr(base string, i int) (string, error) {
	host, portStr, err := net.SplitHostPort(base)
	if err != nil {
		return "", err
	}
	port, err := strconv.Atoi(portStr)
	if err != nil || port<1 || i<0 || i>65535-port {
		return "", fmt.Errorf("bad shard port %q offset %d", portStr, i)
	}
	return net.JoinHostPort(host, strconv.Itoa(port+i)), nil
}

func splitConns(total, shards int) []int {
	out := make([]int, shards)
	base, rem := total/shards, total%shards
	for i := range out {
		out[i] = base
		if i < rem {
			out[i]++
		}
	}
	return out
}

func (b *bench) loadgenJSONPath(i int) string {
	if b.cfg.shards == 1 {
		return filepath.Join(b.outDir, b.cfg.tag+"-loadgen.json")
	}
	return filepath.Join(b.outDir, fmt.Sprintf("%s-loadgen-%d.json", b.cfg.tag, i))
}

func commandWithCPUs(cpus, bin string, args ...string) (*exec.Cmd, error) {
	if cpus == "" {
		return exec.Command(bin, args...), nil
	}
	full := append([]string{"-c", cpus, bin}, args...)
	return exec.Command("taskset", full...), nil
}

func (b *bench) serverPID() int {
	st, err := b.stats()
	if err != nil {
		return 0
	}
	return st.Owner.PID
}

func (b *bench) stats() (serverStats, error) {
	var st serverStats
	err := getJSON(b.serverURL+"/stats?detail=0", &st, b.cfg.requestTO)
	return st, err
}

// All shards are sampled concurrently. One slow verifier cannot multiply
// the controller timeout by the number of hosts, and sample skew is bounded
// by one request deadline rather than N sequential deadlines.
func (b *bench) ping() (pong, error) {
	type reply struct{p pong;err error}
	results:=make(chan reply,len(b.lgURLs))
	for i,u:=range b.lgURLs{
		go func(i int,u string){
			var p pong
			err:=getJSON(u+"/ping",&p,b.cfg.requestTO)
			if err==nil && len(b.remote)>0 && p.Build!=b.remoteBuilds[i]{err=fmt.Errorf("shard %d identity mismatch",i)}
			results<-reply{p,err}
		}(i,u)
	}
	var total pong
	var first error
	for range b.lgURLs{
		r:=<-results
		if r.err!=nil{if first==nil{first=r.err};continue}
		p:=r.p
		total.Established+=p.Established
		total.Sent+=p.Sent
		total.Acked+=p.Acked
		total.Received+=p.Received
		total.Finished+=p.Finished
		total.Clean+=p.Clean
		total.Violations+=p.Violations
	}
	return total,first
}
func(b *bench)postShards(path string,limit time.Duration)error{
	errs:=make(chan error,len(b.lgURLs))
	for _,u:=range b.lgURLs{go func(u string){errs<-postEmpty(u+path,limit)}(u)}
	var first error
	for range b.lgURLs{if err:=<-errs;err!=nil&&first==nil{first=err}}
	return first
}

func(b *bench)owner() (serverStats,error){
	var st serverStats
	err:=getJSON(b.serverURL+"/owner",&st,b.cfg.requestTO)
	return st,err
}
func (b *bench) doUpgrade() {
	rec := upgradeRecord{}
	b.mu.Lock()
	rec.Index = len(b.upgrades) + 1
	b.mu.Unlock()

	before, err := b.owner()
	if err != nil {
		rec.Error = "pre-upgrade stats: " + err.Error()
		b.appendUpgrade(rec)
		return
	}
	rec.FromPID = before.Owner.PID
	rec.RequestedAt = time.Now()
	rec.WindowStart = rec.RequestedAt.Add(-time.Second)
	if err := postEmpty(b.serverURL+"/upgrade", b.cfg.requestTO); err != nil {
		rec.Error = "request upgrade: " + err.Error()
		rec.CompletedAt = time.Now()
		rec.WindowEnd = rec.CompletedAt.Add(2 * time.Second)
		b.appendUpgrade(rec)
		return
	}
	deadline := time.Now().Add(90 * time.Second)
	for time.Now().Before(deadline) {
		st, err := b.owner()
		if err == nil && st.Owner.PID != rec.FromPID && st.Owner.PID>0 && !st.UpgradeActive && !st.Degraded {
			rec.ToPID = st.Owner.PID
			rec.CompletedAt = time.Now()
			rec.ObservedMs = float64(rec.CompletedAt.Sub(rec.RequestedAt).Microseconds()) / 1000
			count,p99,err:=handoffDelta(before.Handoff,st.Handoff)
			if err!=nil{rec.Error="handoff history: "+err.Error()}
			rec.HandoffCount=count
			rec.HandoffP99=p99
			// Cumulative max is a conservative bound for every upgrade.
			rec.HandoffMax = st.Handoff.MaxNs
			rec.WindowEnd = rec.CompletedAt.Add(2 * time.Second)
			time.Sleep(2 * time.Second)
			rec.OldPIDState = pidState(rec.FromPID)
			b.appendUpgrade(rec)
			fmt.Printf("bench: upgrade %d %d -> %d in %.1fms\n", rec.Index, rec.FromPID, rec.ToPID, rec.ObservedMs)
			return
		}
		time.Sleep(100 * time.Millisecond)
	}
	final, _ := b.owner()
	rec.CompletedAt = time.Now()
	rec.WindowEnd = rec.CompletedAt.Add(2 * time.Second)
	rec.Error = "upgrade did not change owner within 90s"
	if final.UpgradeError != "" {
		rec.Error += ": " + final.UpgradeError
	}
	b.appendUpgrade(rec)
}

func (b *bench) appendUpgrade(r upgradeRecord) {
	b.mu.Lock()
	b.upgrades = append(b.upgrades, r)
	b.mu.Unlock()
}

type drainReady struct {
	Ready bool `json:"ready"`
	Failed bool `json:"failed"`
	Pending int64 `json:"pending"`
}

func (b *bench) requestStopLoadgen() error {
	errs := make(chan error,len(b.lgURLs))
	for _, u := range b.lgURLs {
		go func(url string){ errs <- postEmpty(url+"/stop-sending", 10*time.Second) }(u)
	}
	var firstErr error
	for range b.lgURLs {
		if err := <-errs; err != nil && firstErr == nil { firstErr=err }
	}
	if firstErr != nil { return firstErr }
	return b.drainWhenReady(60*time.Second)
}

// A single absolute deadline covers the entire barrier, including all
// shards' admin requests. Failed or missing shards never count as ready.
func (b *bench) drainWhenReady(limit time.Duration) error {
	deadline:=time.Now().Add(limit)
	for time.Now().Before(deadline) {
		ready:=0
		for _,u:=range b.lgURLs {
			remaining:=time.Until(deadline)
			if remaining<=0 { return errors.New("drain barrier timed out") }
			var state drainReady
			if err:=getJSON(u+"/drain-ready",&state,min(remaining,time.Second));err!=nil { continue }
			if state.Failed {return fmt.Errorf("shard %s failed before drain (pending=%d)",u,state.Pending)}
			if state.Ready && state.Pending==0 {ready++}
		}
		if ready==len(b.lgURLs) && ready>0 {
			remaining:=time.Until(deadline)
			if remaining<=0 {return errors.New("drain barrier timed out")}
			return postEmpty(b.serverURL+"/drain",min(remaining,10*time.Second))
		}
		time.Sleep(min(20*time.Millisecond,max(time.Duration(0),time.Until(deadline))))
	}
	return errors.New("drain barrier timed out")
}

func (b *bench) stopLoadgen() {
	for i, cmd := range b.loadgenCmds {
		if cmd == nil || cmd.Process == nil {
			continue
		}
		if len(b.remote)>0 {
			var p pong
			if getJSON(b.lgURLs[i]+"/ping",&p, time.Second)==nil && p.Build==b.remoteBuilds[i] { _=postEmpty(b.lgURLs[i]+"/abort",time.Second) }
		}
		_ = cmd.Process.Signal(syscall.SIGTERM)
		time.Sleep(200 * time.Millisecond)
		_ = cmd.Process.Kill()
	}
}

func (b *bench) stopServer() {
	// Only signal the process group that this benchmark created. A failed
	// startup must never terminate an unrelated service on the admin port.
	if b.serverCmd == nil || b.serverCmd.Process == nil { return }
	pgid := b.serverCmd.Process.Pid
	_ = syscall.Kill(-pgid, syscall.SIGTERM)
	deadline := time.Now().Add(2*time.Second)
	for time.Now().Before(deadline) {
		if syscall.Kill(-pgid,0)==syscall.ESRCH { return }
		time.Sleep(50*time.Millisecond)
	}
	_ = syscall.Kill(-pgid, syscall.SIGKILL)
}

func getJSON(url string, out any, timeout time.Duration) error {
	c := http.Client{Timeout: timeout}
	resp, err := c.Get(url)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		body, _ := io.ReadAll(io.LimitReader(resp.Body, 512))
		return fmt.Errorf("%s: %s: %s", url, resp.Status, strings.TrimSpace(string(body)))
	}
	return json.NewDecoder(resp.Body).Decode(out)
}

func postEmpty(url string, timeout time.Duration) error {
	c := http.Client{Timeout: timeout}
	req, err := http.NewRequest(http.MethodPost, url, bytes.NewReader(nil))
	if err != nil {
		return err
	}
	resp, err := c.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	_, _ = io.Copy(io.Discard, resp.Body)
	if resp.StatusCode != http.StatusOK && resp.StatusCode != http.StatusAccepted {
		return fmt.Errorf("%s: %s", url, resp.Status)
	}
	return nil
}

func pidState(pid int) string {
	if pid <= 0 {
		return "unknown"
	}
	raw, err := os.ReadFile("/proc/" + strconv.Itoa(pid) + "/stat")
	if err != nil {
		return "gone"
	}
	// Field 3 is the process state; comm may contain spaces, so parse after
	// the final ')'.
	s := string(raw)
	if i := strings.LastIndexByte(s, ')'); i >= 0 && i+2 < len(s) {
		switch s[i+2] {
		case 'Z':
			return "zombie"
		case 'X':
			return "gone"
		default:
			return "alive"
		}
	}
	return "unknown"
}

func (b *bench) buildReport(started, measureStart time.Time, elapsed time.Duration, finalServer serverStats, finalLoad loadgen.Result) *report {
	rep := &report{
		Config: map[string]any{
			"conns": b.cfg.conns, "rate": b.cfg.rate, "payload": b.cfg.payload,
			"duration": b.cfg.duration.String(), "warmup": b.cfg.warmup.String(),
			"upgrades": b.cfg.upgrades, "connect_rate": b.cfg.connectRate,
			"reactors": b.cfg.reactors, "interval": b.cfg.interval.String(),
			"server_cpus": b.cfg.serverCPUs, "loadgen_cpus": b.cfg.loadgenCPUs,
			"server_procs": b.cfg.serverProcs, "loadgen_procs": b.cfg.loadgenProcs,
			"source_ips_by_shard":b.sourceIPs, "remote_loadgens":b.remote,
			"loadgen_shards": b.cfg.shards,
			"measure_start": measureStart, "defer_traffic": b.cfg.deferTraffic, "loadgen_epoll": b.cfg.loadgenEpoll,
			"window_progress":b.cfg.windowProgress,"million_acceptance":b.cfg.requireMillion,
		},
		StartedAt: started, EndedAt: time.Now(), ServerBin: b.cfg.serverBin, LoadgenBin: b.cfg.loadgenBin,
		FinalServer: finalServer, FinalLoad: finalLoad,
	}
	rep.Summary.MeasurementSeconds = elapsed.Seconds()
	rep.Summary.MaxRSSBytes = finalServer.Runtime.RSSBytes
	rep.Summary.FinalFDs = finalServer.Runtime.FDs
	rep.Summary.MaxFDs = finalServer.Runtime.FDs
	rep.Summary.MaxGoroutines = finalServer.Runtime.Goroutines
	for _, s := range b.samples {
		if s.RSS > rep.Summary.MaxRSSBytes {
			rep.Summary.MaxRSSBytes = s.RSS
		}
		if s.FDs > rep.Summary.MaxFDs {
			rep.Summary.MaxFDs = s.FDs
		}
	}
	return rep
}

func (b *bench) intervals() []interval {
	var out []interval
	for i := 1; i < len(b.samples); i++ {
		a, z := b.samples[i-1], b.samples[i]
		dt := z.T.Sub(a.T)
		if dt < 100*time.Millisecond {
			continue
		}
		if z.Acked < a.Acked || z.Received < a.Received {
			// The load generator never resets its counters; a decrease would
			// mean the sample is from a different process and must not be used.
			continue
		}
		out = append(out, interval{
			Start: a.T, End: z.T, Mid: a.T.Add(dt / 2),
			Acked: z.Acked - a.Acked, Received: z.Received - a.Received,
		})
	}
	return out
}

func (b *bench) computeRetention(rep *report) {
	// Use actual counters from the measured window, including migration.
	// Do not depend on finding a non-migration interval.
	rep.Summary.SampleCoverageSeconds, rep.Summary.ClientSentRate, rep.Summary.ClientRate, rep.Summary.ServerRate = measuredRates(b.samples)
	ints := b.intervals()
	if len(ints) == 0 {
		return
	}
	var steady []float64
	windows := make([]time.Time, 0, len(rep.Upgrades)*2)
	for _, u := range rep.Upgrades {
		if u.Error != "" || u.ToPID == 0 || u.RequestedAt.IsZero() || u.CompletedAt.IsZero() {
			continue
		}
		ws := u.RequestedAt.Add(-2 * time.Second)
		we := u.CompletedAt.Add(3 * time.Second)
		windows = append(windows, ws, we)
	}
	isMigration := func(t time.Time) bool {
		for i := 0; i+1 < len(windows); i += 2 {
			if !t.Before(windows[i]) && !t.After(windows[i+1]) {
				return true
			}
		}
		return false
	}
	for _, in := range ints {
		rate := float64(in.Acked+in.Received) / in.End.Sub(in.Start).Seconds()
		if !isMigration(in.Mid) {
			steady = append(steady, rate)
		}
	}
	if len(steady) == 0 {
		return
	}
	sort.Float64s(steady)
	rep.Summary.SteadyCombinedRate = median(steady)
	var rets []float64
	for i := range rep.Upgrades {
		u := &rep.Upgrades[i]
		if u.Error != "" || u.ToPID == 0 {
			continue
		}
		var msgs int64
		var secs float64
		for _, in := range ints {
			if !in.Mid.Before(u.WindowStart) && !in.Mid.After(u.WindowEnd) {
				msgs += in.Acked + in.Received
				secs += in.End.Sub(in.Start).Seconds()
			}
		}
		if secs > 0 {
			u.WindowRate = float64(msgs) / secs
			u.Retention = 100 * u.WindowRate / rep.Summary.SteadyCombinedRate
			rets = append(rets, u.Retention)
		}
	}
	if len(rets) > 0 {
		rep.Summary.MinRetention = rets[0]
		sum := 0.0
		for _, r := range rets {
			if r < rep.Summary.MinRetention {
				rep.Summary.MinRetention = r
			}
			sum += r
		}
		rep.Summary.AvgRetention = sum / float64(len(rets))
	}
}

func median(sorted []float64) float64 {
	n := len(sorted)
	if n == 0 {
		return 0
	}
	if n%2 == 1 {
		return sorted[n/2]
	}
	return (sorted[n/2-1] + sorted[n/2]) / 2
}

func (b *bench) evaluate(rep *report) {
	c := rep.FinalLoad.Counters
	oldAlive := []int{}
	oldZombie := []int{}
	for _, u := range rep.Upgrades {
		if u.FromPID == 0 {
			continue
		}
		switch pidState(u.FromPID) {
		case "alive":
			oldAlive = append(oldAlive, u.FromPID)
		case "zombie":
			oldZombie = append(oldZombie, u.FromPID)
		case "gone":
			// old process fully reaped
		}
	}
	rep.Summary.OldPIDsAlive = oldAlive
	rep.Summary.OldPIDsZombie = oldZombie
	rep.Summary.UpgradesCompleted = len(rep.Upgrades)
	for _, u := range rep.Upgrades {
		if u.Error != "" || u.ToPID == 0 {
			rep.Summary.UpgradesCompleted--
		}
	}
	// The baseline is the steady-state descriptor count, not the smallest
	// number ever seen. During each handoff the retiring process is closing its
	// descriptors, and one sample from that process is ~90K lower; using it
	// would make any peak look like a leak. Only samples with every connection
	// active describe steady state.
	baselineFDs := 0
	for _, s := range b.samples {
		if s.FDs <= 0 || s.Active != int64(b.cfg.conns) {
			continue
		}
		if baselineFDs == 0 || s.FDs < baselineFDs {
			baselineFDs = s.FDs
		}
	}
	if baselineFDs == 0 {
		for _, s := range b.samples {
			if s.FDs > 0 && (baselineFDs == 0 || s.FDs < baselineFDs) {
				baselineFDs = s.FDs
			}
		}
	}
	rep.Summary.BaselineFDs = baselineFDs

	final := rep.FinalServer
	finalClientFrames := c["client_frames_sent"]
	finalAcked := c["client_frames_acked"]
	p99Ack := rep.FinalLoad.AckLatency.P99Ns
	handoff := final.Handoff
	add := func(name, target string, pass bool, observed string) {
		rep.Summary.Gates = append(rep.Summary.Gates, gate{Name: name, Target: target, Observed: observed, Pass: pass})
	}
	add("established connections", fmt.Sprintf("=%d", b.cfg.conns), rep.FinalLoad.Established == int64(b.cfg.conns), strconv.FormatInt(rep.FinalLoad.Established, 10))
	add("verification violations", "= 0", rep.FinalLoad.Violations == 0, strconv.FormatInt(rep.FinalLoad.Violations, 10))
	add("clean END frames", fmt.Sprintf("=%d", b.cfg.conns), rep.FinalLoad.CleanEnds == int64(b.cfg.conns), strconv.FormatInt(rep.FinalLoad.CleanEnds, 10))
	progress:=rep.FinalLoad.Progress
	add("per-connection bidirectional progress","every original connection sends and receives",progress.Count==int64(b.cfg.conns)&&progress.MinSent>0&&progress.MinReceived>0,fmt.Sprintf("count=%d min_sent=%d min_received=%d",progress.Count,progress.MinSent,progress.MinReceived))
	if b.cfg.windowProgress {
		w:=rep.FinalLoad.WindowProgress
		clientOffered:=int64(b.cfg.duration.Seconds()*b.cfg.rate)
		clientMin:=max(int64(1),int64(float64(clientOffered)*0.99))
		serverMin:=max(int64(1),int64(float64(b.cfg.duration)/float64(b.cfg.interval)*0.99))
		add("fixed per-connection window","all connections; exact duration; valid accounting",w.Count==int64(b.cfg.conns)&&w.DurationNS==int64(b.cfg.duration)&&w.Invalid==0,fmt.Sprintf("count=%d duration=%dns invalid=%d",w.Count,w.DurationNS,w.Invalid))
		add("per-connection offered slots",fmt.Sprintf(">= %d",clientOffered),w.MinOffered>=clientOffered,fmt.Sprintf("min=%d offered=%d missed=%d",w.MinOffered,w.Offered,w.MissedSlots))
		add("per-connection in-window delivery",fmt.Sprintf("sent+acked >= %d; received >= %d",clientMin,serverMin),w.MinSent>=clientMin&&w.MinAcked>=clientMin&&w.MinReceived>=serverMin,fmt.Sprintf("sent=%d acked=%d received=%d max_recv_gap=%s",w.MinSent,w.MinAcked,w.MinReceived,time.Duration(w.MaxReceiveGapNS)))
		if b.cfg.requireMillion{add("missed client schedule slots","= 0",w.MissedSlots==0,strconv.FormatInt(w.MissedSlots,10))}
	}
	add("per-connection migration markers",fmt.Sprintf("exactly %d per connection",b.cfg.upgrades),progress.Count==int64(b.cfg.conns)&&progress.MinMigrations==int64(b.cfg.upgrades)&&progress.MaxMigrations==int64(b.cfg.upgrades),fmt.Sprintf("min=%d max=%d",progress.MinMigrations,progress.MaxMigrations))
	add("reconnects", "= 0", c["reconnects"] == 0, strconv.FormatInt(c["reconnects"], 10))
	add("resets", "= 0", c["resets"] == 0, strconv.FormatInt(c["resets"], 10))
	add("cookie changes", "= 0", c["cookie_changes"] == 0, strconv.FormatInt(c["cookie_changes"], 10))
	add("endpoint changes", "= 0", c["endpoint_changes"] == 0, strconv.FormatInt(c["endpoint_changes"], 10))
	add("sequence errors", "= 0", c["server_seq_errors"]+c["ack_seq_errors"] == 0, fmt.Sprintf("%d/%d", c["server_seq_errors"], c["ack_seq_errors"]))
	add("digest errors", "= 0", c["ack_digest_failures"]+c["server_checksum"] == 0, fmt.Sprintf("%d/%d", c["ack_digest_failures"], c["server_checksum"]))
	add("payload/end mismatches", "= 0", c["server_pattern"]+c["server_size"]+c["end_mismatch"] == 0, fmt.Sprintf("%d/%d/%d", c["server_pattern"], c["server_size"], c["end_mismatch"]))
	add("unacked client frames", "= 0", finalClientFrames == finalAcked, fmt.Sprintf("%d/%d", finalAcked, finalClientFrames))
	add("coordinated drain", "no errors", b.drainError=="",b.drainError)
	// Retention alone can pass even at a fraction of the configured load.
	// Allow at most 1% measurement-window deviation in each direction.
	clientTarget := float64(b.cfg.conns) * b.cfg.rate
	serverTarget := float64(b.cfg.conns) / b.cfg.interval.Seconds()
	add("measurement sample coverage", ">= 98% of duration", rep.Summary.SampleCoverageSeconds >= b.cfg.duration.Seconds()*0.98, fmt.Sprintf("%.3fs", rep.Summary.SampleCoverageSeconds))
	add("absolute client sent rate", fmt.Sprintf(">= %.0f/s", clientTarget*0.99), meetsRate(rep.Summary.ClientSentRate, clientTarget), fmt.Sprintf("%.0f/s", rep.Summary.ClientSentRate))
	add("absolute client ACK rate", fmt.Sprintf(">= %.0f/s", clientTarget*0.99), meetsRate(rep.Summary.ClientRate, clientTarget), fmt.Sprintf("%.0f/s", rep.Summary.ClientRate))
	add("absolute server delivery rate", fmt.Sprintf(">= %.0f/s", serverTarget*0.99), meetsRate(rep.Summary.ServerRate, serverTarget), fmt.Sprintf("%.0f/s", rep.Summary.ServerRate))
	add("upgrades completed", fmt.Sprintf("=%d", b.cfg.upgrades), rep.Summary.UpgradesCompleted == b.cfg.upgrades, strconv.Itoa(rep.Summary.UpgradesCompleted))
	if b.cfg.upgrades > 0 {
		inWindow := 0
		if start, ok := rep.Config["measure_start"].(time.Time); ok {
			end := start.Add(time.Duration(rep.Summary.MeasurementSeconds * float64(time.Second)))
			for _, u := range rep.Upgrades {
				if u.Error == "" && u.ToPID != 0 && !u.RequestedAt.Before(start) && !u.CompletedAt.After(end) {
					inWindow++
				}
			}
		}
		add("upgrades inside measurement", fmt.Sprintf("=%d", b.cfg.upgrades), inWindow == b.cfg.upgrades, strconv.Itoa(inWindow))
	}
	if b.cfg.windowProgress {
		add("end-to-end client DATA totals","server accepts every client DATA",final.Counters["client_frames"]==finalClientFrames,fmt.Sprintf("server=%d verifier=%d",final.Counters["client_frames"],finalClientFrames))
		add("end-to-end server DATA totals","verifier receives every server DATA",final.Counters["server_frames"]==c["server_frames"],fmt.Sprintf("server=%d verifier=%d",final.Counters["server_frames"],c["server_frames"]))
		add("complete migration metric history",fmt.Sprintf("=%d",b.cfg.upgrades),final.Counters["metrics_transfers"]==int64(b.cfg.upgrades),strconv.FormatInt(final.Counters["metrics_transfers"],10))
	}
	if b.cfg.requireMillion {
		add("missed server schedule slots (whole run)","= 0",final.Counters["missed_schedules"]==0,strconv.FormatInt(final.Counters["missed_schedules"],10))
	}
	add("migration ambiguous", "= 0", final.Counters["migration_ambiguous"] == 0, strconv.FormatInt(final.Counters["migration_ambiguous"], 10))
	add("old processes alive", "= 0", len(oldAlive) == 0, fmt.Sprintf("%v", oldAlive))
	// Retention and handoff latency only exist when an upgrade ran. With zero
	// upgrades these gates are not applicable; reporting them as 0% would be
	// a false failure and as pass would be a false success.
	if b.cfg.upgrades > 0 {
		add("throughput retention", ">= 90%", rep.Summary.MinRetention >= 90, fmt.Sprintf("%.1f%%", rep.Summary.MinRetention))
		allPerUpgrade:=len(rep.Upgrades)==b.cfg.upgrades
		var worst int64
		for _,u:=range rep.Upgrades{
			worst=max(worst,u.HandoffP99)
			if u.Error!=""||u.HandoffCount!=int64(b.cfg.conns)||u.HandoffP99<=0||u.HandoffP99>=50_000_000{allPerUpgrade=false}
		}
		add("each upgrade handoff count and p99",fmt.Sprintf("%d observations per upgrade; p99 < 50ms",b.cfg.conns),allPerUpgrade,fmt.Sprintf("worst per-upgrade p99 %.2fms",float64(worst)/1e6))
		add("handoff p99", "< 50ms", handoff.P99Ns > 0 && handoff.P99Ns < 50_000_000, fmt.Sprintf("%.2fms", float64(handoff.P99Ns)/1e6))
		add("handoff max", "< 500ms", handoff.MaxNs > 0 && handoff.MaxNs < 500_000_000, fmt.Sprintf("%.2fms", float64(handoff.MaxNs)/1e6))
	} else {
		rep.Summary.Notes = append(rep.Summary.Notes, "no upgrade requested: retention and handoff gates not applicable")
	}
	add("ACK p99", "< 100ms", p99Ack > 0 && p99Ack < 100_000_000, fmt.Sprintf("%.2fms", float64(p99Ack)/1e6))
	add("server RSS", "< 1GiB", rep.Summary.MaxRSSBytes < 1<<30, fmt.Sprintf("%.1f MiB", float64(rep.Summary.MaxRSSBytes)/(1<<20)))
	add("FD peak", fmt.Sprintf("limit %d", baselineFDs+256), rep.Summary.MaxFDs > 0 && rep.Summary.MaxFDs <= baselineFDs+256, fmt.Sprintf("%d (base %d)", rep.Summary.MaxFDs, baselineFDs))
	add("FD after drain", "< 200", rep.Summary.FinalFDs >= 0 && rep.Summary.FinalFDs < 200, strconv.Itoa(rep.Summary.FinalFDs))
	add("active after drain", "= 0", final.Counters["active"] == 0, strconv.FormatInt(final.Counters["active"], 10))
	add("server graceful drain",fmt.Sprintf("=%d",b.cfg.conns),final.Counters["closed_drain"]==int64(b.cfg.conns),strconv.FormatInt(final.Counters["closed_drain"],10))
	add("server-side close errors","= 0",final.Counters["closed_read_error"]+final.Counters["closed_write_error"]+final.Counters["closed_epoll"]+final.Counters["closed_protocol"]==0,fmt.Sprintf("read=%d write=%d epoll=%d protocol=%d",final.Counters["closed_read_error"],final.Counters["closed_write_error"],final.Counters["closed_epoll"],final.Counters["closed_protocol"]))
	add("measured duration", ">= target", rep.Summary.MeasurementSeconds >= b.cfg.duration.Seconds()*0.98, fmt.Sprintf("%.1fs", rep.Summary.MeasurementSeconds))

	all := true
	for _, g := range rep.Summary.Gates {
		if !g.Pass {
			all = false
		}
	}
	rep.Summary.AllPass = all
	if len(oldZombie) > 0 {
		rep.Summary.Notes = append(rep.Summary.Notes,
			fmt.Sprintf("%d old owner process(es) are zombies (terminated, no fds; container init does not reap them): %v", len(oldZombie), oldZombie))
	}
}

func maxInt(a, b int) int {
	if a > b {
		return a
	}
	return b
}

// mergeLoadgenResults combines independent load generator processes into one
// result. Counters and histogram buckets add. Percentiles come only from the
// merged buckets, so no number is invented. Shards must share one bucket
// layout; a mismatch is an error, never a silent average.
func mergeLoadgenResults(parts []loadgen.Result) (loadgen.Result, error) {
	if len(parts) == 0 {
		return loadgen.Result{}, errors.New("no load generator results to merge")
	}
	out := parts[0]
	out.Counters = map[string]int64{}
	out.Builds = map[string]int64{}
	out.PIDs = map[string]int64{}
	out.Errors = nil
	out.Violations, out.CleanEnds, out.Established, out.AckPending = 0, 0, 0, 0
	out.StopRequested = true
	out.Progress=loadgen.ConnectionProgress{}
	out.WindowProgress=loadgen.WindowProgress{}
	for _, p := range parts {
		for k, v := range p.Counters {
			out.Counters[k] += v
		}
		for k, v := range p.Builds {
			out.Builds[k] += v
		}
		for k, v := range p.PIDs {
			out.PIDs[k] += v
		}
		for _, e := range p.Errors {
			if len(out.Errors) < 32 {
				out.Errors = append(out.Errors, e)
			}
		}
		out.Violations += p.Violations
		out.CleanEnds += p.CleanEnds
		out.Established += p.Established
		out.AckPending += p.AckPending
		out.Progress.Merge(p.Progress)
		out.WindowProgress.Merge(p.WindowProgress)
		out.StopRequested = out.StopRequested && p.StopRequested
	}
	var err error
	merge := func(dst *telemetry.HistogramView, pick func(loadgen.Result) telemetry.HistogramView) {
		views := make([]telemetry.HistogramView, 0, len(parts))
		for _, p := range parts {
			views = append(views, pick(p))
		}
		v, verr := mergeHistogramViews(views)
		if verr != nil && err == nil {
			err = verr
		}
		*dst = v
	}
	merge(&out.AckLatency, func(p loadgen.Result) telemetry.HistogramView { return p.AckLatency })
	merge(&out.ScheduleLag, func(p loadgen.Result) telemetry.HistogramView { return p.ScheduleLag })
	merge(&out.ServerGap, func(p loadgen.Result) telemetry.HistogramView { return p.ServerGap })
	merge(&out.WriteLatency, func(p loadgen.Result) telemetry.HistogramView { return p.WriteLatency })
	merge(&out.AckTransport, func(p loadgen.Result) telemetry.HistogramView { return p.AckTransport })
	merge(&out.AckProcess, func(p loadgen.Result) telemetry.HistogramView { return p.AckProcess })
	merge(&out.AckFromWrite, func(p loadgen.Result) telemetry.HistogramView { return p.AckFromWrite })
	merge(&out.Upstream, func(p loadgen.Result) telemetry.HistogramView { return p.Upstream })
	merge(&out.Downstream, func(p loadgen.Result) telemetry.HistogramView { return p.Downstream })
	merge(&out.ServerProc, func(p loadgen.Result) telemetry.HistogramView { return p.ServerProc })
	merge(&out.Connect, func(p loadgen.Result) telemetry.HistogramView { return p.Connect })
	merge(&out.Handshake, func(p loadgen.Result) telemetry.HistogramView { return p.Handshake })
	if err != nil {
		return out, err
	}
	var windows []telemetry.HistogramView
	for _, p := range parts {
		if p.WindowAck != nil {
			windows = append(windows, *p.WindowAck)
		}
	}
	if len(windows) > 0 {
		v, verr := mergeHistogramViews(windows)
		if verr != nil {
			return out, verr
		}
		out.WindowAck = &v
	}
	out.Note = fmt.Sprintf("aggregated from %d load generator processes", len(parts))
	return out, nil
}

// mergeHistogramViews adds bucket counts of identical layouts and recomputes
// every percentile from the sum.
func mergeHistogramViews(views []telemetry.HistogramView) (telemetry.HistogramView, error) {
	var out telemetry.HistogramView
	var bounds, counts []int64
	for _, v := range views {
		if len(v.Buckets) == 0 {
			continue
		}
		if bounds == nil {
			bounds = make([]int64, len(v.Buckets))
			counts = make([]int64, len(v.Buckets))
			for i := range v.Buckets {
				bounds[i] = v.Buckets[i].UpperNs
			}
		}
		if len(v.Buckets) != len(bounds) {
			return out, errors.New("loadgen shards use different histogram bucket layouts")
		}
		for i := range v.Buckets {
			if v.Buckets[i].UpperNs != bounds[i] {
				return out, errors.New("loadgen shards use different histogram bucket layouts")
			}
			counts[i] += v.Buckets[i].Count
		}
		out.Count += v.Count
		out.SumNs += v.SumNs
		if v.MinNs > 0 && (out.MinNs == 0 || v.MinNs < out.MinNs) {
			out.MinNs = v.MinNs
		}
		if v.MaxNs > out.MaxNs {
			out.MaxNs = v.MaxNs
		}
	}
	if bounds == nil || out.Count == 0 {
		return out, nil
	}
	out.Buckets = make([]telemetry.BucketView, len(bounds))
	for i := range bounds {
		out.Buckets[i] = telemetry.BucketView{UpperNs: bounds[i], Count: counts[i]}
	}
	quantile := func(q float64) (int64, telemetry.BucketRange) {
		target := int64(math.Ceil(q * float64(out.Count)))
		var sum int64
		for i := range counts {
			sum += counts[i]
			if sum >= target {
				r := telemetry.BucketRange{HighNs: bounds[i]}
				if i > 0 {
					r.LowNs = bounds[i-1]
				}
				return bounds[i], r
			}
		}
		return bounds[len(bounds)-1], telemetry.BucketRange{HighNs: bounds[len(bounds)-1]}
	}
	out.PercentileBounds = map[string]telemetry.BucketRange{}
	var r telemetry.BucketRange
	out.P50Ns, r = quantile(0.50)
	out.PercentileBounds["p50"] = r
	out.P95Ns, r = quantile(0.95)
	out.PercentileBounds["p95"] = r
	out.P99Ns, r = quantile(0.99)
	out.PercentileBounds["p99"] = r
	out.P999Ns, r = quantile(0.999)
	out.PercentileBounds["p999"] = r
	return out, nil
}
