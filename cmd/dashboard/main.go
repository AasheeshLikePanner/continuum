// Command dashboard renders live Continuum telemetry in a terminal. It only
// reads the admin endpoints and never touches the data path. All values are
// sampled from the running processes; nothing is simulated or smoothed.
package main

import (
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"net/http"
	"os"
	"strings"
	"time"

	"github.com/aasheesh/continuum/internal/telemetry"
)

type serverStats struct {
	Owner struct {
		PID         int    `json:"pid"`
		Build       string `json:"build"`
		Incarnation uint32 `json:"incarnation"`
		Role        string `json:"role"`
		StartedAt   string `json:"started_at"`
	} `json:"owner"`
	Counters      map[string]int64        `json:"counters"`
	Handoff       telemetry.HistogramView `json:"handoff"`
	Batch         telemetry.HistogramView `json:"batch"`
	Runtime       telemetry.Runtime       `json:"runtime"`
	KernelTCP     telemetry.SockStat      `json:"kernel_tcp"`
	Reactors      []telemetry.ReactorView `json:"reactors"`
	Migration     telemetry.MigrationView `json:"migration"`
	UpgradeActive bool                    `json:"upgrade_active"`
	Degraded      bool                    `json:"degraded"`
	Draining      bool                    `json:"draining"`
	UpgradeError  string                  `json:"upgrade_error,omitempty"`
}

type loadgenStats struct {
	Counters map[string]int64 `json:"counters"`
	Ack      telemetry.HistogramView `json:"ack_latency"`
	WindowAck *telemetry.HistogramView `json:"window_ack,omitempty"`
	Runtime  telemetry.Runtime `json:"runtime"`
	Violations int64 `json:"violations"`
	CleanEnds int64 `json:"clean_ends"`
	Established int64 `json:"established"`
	AckPending int64 `json:"ack_pending"`
}

type dash struct {
	serverURL  string
	loadgenURL string
	interval   time.Duration
	once       bool
	color      bool

	prev        time.Time
	prevSrv     map[string]int64
	prevLG      map[string]int64
	lastSrv     *serverStats
	lastLG      *loadgenStats
	lastErr     string
}

func main() {
	d := &dash{}
	flag.StringVar(&d.serverURL, "server", "http://127.0.0.1:9001", "server admin URL")
	flag.StringVar(&d.loadgenURL, "loadgen", "http://127.0.0.1:9101", "loadgen admin URL (optional)")
	flag.DurationVar(&d.interval, "interval", time.Second, "refresh interval")
	flag.BoolVar(&d.once, "once", false, "render once and exit")
	noColor := flag.Bool("no-color", false, "disable ANSI colors")
	flag.Parse()
	d.color = !*noColor && isTTY()

	for {
		d.poll()
		d.render()
		if d.once {
			return
		}
		time.Sleep(d.interval)
	}
}

func isTTY() bool {
	fi, err := os.Stdout.Stat()
	return err == nil && fi.Mode()&os.ModeCharDevice != 0
}

func (d *dash) poll() {
	var srv serverStats
	if err := getJSON(d.serverURL+"/stats", &srv); err == nil {
		d.lastSrv = &srv
	} else {
		d.lastErr = "server: " + err.Error()
	}
	if d.loadgenURL != "" {
		var lg loadgenStats
		if err := getJSON(d.loadgenURL+"/stats", &lg); err == nil {
			d.lastLG = &lg
		} else {
			d.lastErr += " loadgen: " + err.Error()
		}
	}
}

func getJSON(url string, out any) error {
	c := http.Client{Timeout: 2 * time.Second}
	resp, err := c.Get(url)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 256))
		return fmt.Errorf("%s", resp.Status)
	}
	return json.NewDecoder(resp.Body).Decode(out)
}

func (d *dash) paint(code, s string) string {
	if !d.color {
		return s
	}
	return "\x1b[" + code + "m" + s + "\x1b[0m"
}

func (d *dash) render() {
	if !d.once {
		fmt.Print("\x1b[H\x1b[2J")
	}
	w := 96
	line := strings.Repeat("=", w)
	fmt.Println(d.paint("1;36", "CONTINUUM // live telemetry"), " ", time.Now().Format("2006-01-02 15:04:05"), "  interval", d.interval)
	fmt.Println(d.paint("36", line))
	s := d.lastSrv
	if s == nil {
		fmt.Println("waiting for server at", d.serverURL, d.lastErr)
		return
	}

	now := time.Now()
	secs := 0.0
	if !d.prev.IsZero() {
		secs = now.Sub(d.prev).Seconds()
	}
	rate := func(prev, cur map[string]int64, key string) float64 {
		if secs <= 0 || prev == nil {
			return 0
		}
		v := cur[key] - prev[key]
		if v < 0 {
			return 0
		}
		return float64(v) / secs
	}
	c := s.Counters
	active := c["active"]
	fmt.Printf("%s  pid=%d build=%s incarnation=%d role=%s\n",
		d.paint("1", "OWNER"), s.Owner.PID, s.Owner.Build, s.Owner.Incarnation, s.Owner.Role)
	phase := s.Migration.Phase
	if phase == "" {
		phase = "idle"
	}
	flags := []string{}
	if s.UpgradeActive || s.Migration.InProgress {
		flags = append(flags, d.paint("33", "UPGRADE"))
	}
	if s.Degraded {
		flags = append(flags, d.paint("31", "DEGRADED"))
	}
	if s.Draining {
		flags = append(flags, d.paint("33", "DRAINING"))
	}
	fmt.Printf("phase=%-24s active=%d quiescing=%d accepted=%d closed=%d %s\n",
		phase, active, c["quiescing"], c["accepted"], c["closed"], strings.Join(flags, " "))
	if s.UpgradeError != "" {
		fmt.Println(d.paint("31", "last error: "+s.UpgradeError))
	}
	if s.Owner.StartedAt != "" {
		if t, err := time.Parse(time.RFC3339Nano, s.Owner.StartedAt); err == nil {
			fmt.Printf("uptime=%s  migration_conns=%d batches=%d listener_transfers=%d ambiguous=%d\n",
				time.Since(t).Truncate(time.Second), c["migration_conns"], c["migration_batches"], c["listener_transfers"], c["migration_ambiguous"])
		}
	}

	fmt.Println(d.paint("36", line))
	fmt.Println(d.paint("1", "THROUGHPUT (per second)      client frames   server frames   ACKs"))
	fmt.Printf("%28s %15.0f %15.0f %6.0f\n", "current:", rate(d.prevSrv, c, "client_frames"), rate(d.prevSrv, c, "server_frames"), rate(d.prevSrv, c, "acks_sent"))
	fmt.Printf("totals: client=%d server=%d acks=%d bytes_in=%.1fMiB bytes_out=%.1fMiB\n",
		c["client_frames"], c["server_frames"], c["acks_sent"],
		float64(c["bytes_in"])/(1<<20), float64(c["bytes_out"])/(1<<20))

	fmt.Println(d.paint("36", line))
	fmt.Println(d.paint("1", "LATENCY                     p50        p95        p99       p999        max"))
	row := func(name string, h telemetry.HistogramView) {
		if h.Count == 0 {
			fmt.Printf("%-20s %10s %10s %10s %10s %10s\n", name, "-", "-", "-", "-", "-")
			return
		}
		fmt.Printf("%-20s %10s %10s %10s %10s %10s\n", name,
			ms(h.P50Ns), ms(h.P95Ns), ms(h.P99Ns), ms(h.P999Ns), ms(h.MaxNs))
	}
	row("handoff", s.Handoff)
	row("migration batch", s.Batch)
	if lg := d.lastLG; lg != nil {
		row("client ACK", lg.Ack)
		if lg.WindowAck != nil {
			row("ACK measured window", *lg.WindowAck)
		}
	}

	fmt.Println(d.paint("36", line))
	fmt.Println(d.paint("1", "REACTORS"))
	fmt.Printf("%5s %12s %10s %8s %9s\n", "id", "active", "quiescing", "ready", "timers")
	for _, r := range s.Reactors {
		fmt.Printf("%5d %12d %10d %8d %9d\n", r.ID, r.Active, r.Quiesce, r.Ready, r.Timers)
	}

	fmt.Println(d.paint("36", line))
	rt := s.Runtime
	fmt.Printf("%s rss=%.1fMiB heap=%.1fMiB stack=%.1fMiB goroutines=%d threads=%d fds=%d gc=%d pause=%.1fms sched_p99=%s\n",
		d.paint("1", "RUNTIME"), float64(rt.RSSBytes)/(1<<20), float64(rt.HeapBytes)/(1<<20),
		float64(rt.StackInuse)/(1<<20), rt.Goroutines, rt.Threads, rt.FDs, rt.GCCount,
		float64(rt.GCPauseTotal)/1e6, ns(rt.SchedP99Ns))
	fmt.Printf("kernel TCP sockets: inuse=%d timewait=%d orphan=%d\n", s.KernelTCP.InUse, s.KernelTCP.TimeWait, s.KernelTCP.Orphan)

	if lg := d.lastLG; lg != nil {
		fmt.Println(d.paint("36", line))
		lc := lg.Counters
		pending := lc["client_frames_sent"] - lc["client_frames_acked"]
		fmt.Printf("%s established=%d clean=%d violations=%d migrated_markers=%d cookie_changes=%d\n",
			d.paint("1", "LOADGEN"), lg.Established, lg.CleanEnds, lg.Violations, lc["migrated_markers"], lc["cookie_changes"])
		fmt.Printf("sent=%d acked=%d pending=%d received=%d reconnects=%d resets=%d missed=%d rss=%.1fMiB goroutines=%d\n",
			lc["client_frames_sent"], lc["client_frames_acked"], pending, lc["server_frames"],
			lc["reconnects"], lc["resets"], lc["missed_schedules"],
			float64(lg.Runtime.RSSBytes)/(1<<20), lg.Runtime.Goroutines)
		fmt.Printf("client ack rate=%.0f/s  server frames rate=%.0f/s\n",
			rate(d.prevLG, lc, "client_frames_acked"), rate(d.prevLG, lc, "server_frames"))
	}
	if d.lastErr != "" {
		fmt.Println(d.paint("31", "poll: "+d.lastErr))
	}
	fmt.Println(d.paint("36", line))

	d.prev = now
	d.prevSrv = copyMap(s.Counters)
	if d.lastLG != nil {
		d.prevLG = copyMap(d.lastLG.Counters)
	}
	d.lastErr = ""
}

func copyMap(in map[string]int64) map[string]int64 {
	out := make(map[string]int64, len(in))
	for k, v := range in {
		out[k] = v
	}
	return out
}

func ms(ns int64) string {
	if ns <= 0 {
		return "-"
	}
	return fmt.Sprintf("%.2fms", float64(ns)/1e6)
}

func ns(ns int64) string {
	if ns <= 0 {
		return "-"
	}
	return time.Duration(ns).String()
}
