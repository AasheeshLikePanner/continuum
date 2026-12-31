// Package loadgen is the independent verification client. It speaks the
// documented wire protocol with its own parser, never reconnects, and validates
// every server sequence, payload, digest, acknowledgement and socket cookie.
package loadgen

import (
	"bufio"
	"bytes"
	"crypto/rand"
	"encoding/binary"
	"encoding/csv"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/pprof"
	"net/netip"
	"os"
	"sort"
	"strconv"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"golang.org/x/sys/unix"

	cp "github.com/aasheesh/continuum/internal/clientproto"
	"github.com/aasheesh/continuum/internal/monotime"
	"github.com/aasheesh/continuum/internal/telemetry"
)

type Config struct {
	Addr           string
	AdminAddr      string
	ServerAdmin    string
	Conns          int
	Rate           float64
	Payload        int
	SourceIPs      []string
	ConnectRate    int
	ConnectTimeout time.Duration
	SendTimeout    time.Duration
	EndTimeout     time.Duration
	StopAfter      time.Duration
	JSONPath       string
	CSVPath        string
	Build          string
	Epoll          bool // independent bounded event-loop verifier
	RemoteClock    bool // timestamps on server and client have different origins
}

func (c *Config) defaults() {
	if c.Rate <= 0 {
		c.Rate = 1
	}
	if c.Payload <= 0 {
		c.Payload = 128
	}
	if c.ConnectRate <= 0 {
		c.ConnectRate = 2000
	}
	if c.ConnectTimeout <= 0 {
		c.ConnectTimeout = 15 * time.Second
	}
	if c.SendTimeout <= 0 {
		c.SendTimeout = 5 * time.Second
	}
	if c.EndTimeout <= 0 {
		c.EndTimeout = 120 * time.Second
	}
	if c.Build == "" {
		c.Build = "loadgen"
	}
}

type Metrics struct {
	Attempted      atomic.Int64
	Established    atomic.Int64
	Connected      atomic.Int64
	ConnectFailed  atomic.Int64
	HandshakeFail  atomic.Int64
	Handshaken     atomic.Int64
	Finished       atomic.Int64
	CleanEnds      atomic.Int64
	Reconnects     atomic.Int64
	EOFBeforeEnd   atomic.Int64
	Resets         atomic.Int64
	Timeouts       atomic.Int64
	WriteErrors    atomic.Int64
	ReadErrors     atomic.Int64
	ProtocolErrors atomic.Int64

	ClientSent        atomic.Int64
	ClientFramesAcked atomic.Int64
	AckDigestFails    atomic.Int64
	AckSeqErrors      atomic.Int64
	AckUnackedFinal   atomic.Int64
	DuplicateAcks     atomic.Int64

	ServerFrames    atomic.Int64
	ServerSeqErrors atomic.Int64
	ServerChecksum  atomic.Int64
	ServerPattern   atomic.Int64
	ServerSize      atomic.Int64
	EndMismatch     atomic.Int64
	UnexpectedFrame atomic.Int64

	MigratedMarkers atomic.Int64
	ClientsMigrated atomic.Int64
	CookieChanges   atomic.Int64
	EndpointChanges atomic.Int64

	MissedSchedules atomic.Int64
	AckSendTimeRace atomic.Int64
	ClockAnomalies  atomic.Int64
	LateWriteStamp  atomic.Int64
	UpstreamNeg     atomic.Int64
	ServerProcNeg   atomic.Int64
	DownstreamNeg   atomic.Int64

	windowAck   atomic.Pointer[telemetry.Histogram]
	measurement atomic.Pointer[measurementWindow]

	AckLatency    *telemetry.Histogram
	WriteLatency  *telemetry.Histogram
	AckTransport  *telemetry.Histogram
	AckProcess    *telemetry.Histogram
	AckFromWrite  *telemetry.Histogram
	Upstream      *telemetry.Histogram
	Downstream    *telemetry.Histogram
	ServerProc    *telemetry.Histogram
	ScheduleLag   *telemetry.Histogram
	ServerGap     *telemetry.Histogram
	ConnectTime   *telemetry.Histogram
	HandshakeTime *telemetry.Histogram

	mu     sync.Mutex
	builds map[string]int64
	pids   map[string]int64
	errs   []string
}

func newMetrics() *Metrics {
	return &Metrics{
		AckLatency:    telemetry.NewHistogram("ack_latency"),
		WriteLatency:  telemetry.NewHistogram("write_latency"),
		AckTransport:  telemetry.NewHistogram("ack_transport"),
		AckProcess:    telemetry.NewHistogram("ack_process"),
		AckFromWrite:  telemetry.NewHistogram("ack_from_write"),
		Upstream:      telemetry.NewHistogram("upstream"),
		Downstream:    telemetry.NewHistogram("downstream"),
		ServerProc:    telemetry.NewHistogram("server_proc"),
		ScheduleLag:   telemetry.NewHistogram("schedule_lag"),
		ServerGap:     telemetry.NewHistogram("server_gap"),
		ConnectTime:   telemetry.NewHistogram("connect"),
		HandshakeTime: telemetry.NewHistogram("handshake"),
		builds:        make(map[string]int64),
		pids:          make(map[string]int64),
	}
}

func (m *Metrics) err(format string, args ...any) {
	msg := fmt.Sprintf(format, args...)
	m.mu.Lock()
	if len(m.errs) < 32 {
		m.errs = append(m.errs, msg)
	}
	m.mu.Unlock()
}

func (m *Metrics) noteBuild(build string, pid uint32) {
	m.mu.Lock()
	m.builds[build]++
	m.pids[strconv.FormatUint(uint64(pid), 10)]++
	m.mu.Unlock()
}

// ackRecord is one unacknowledged client DATA frame. ACKs are cumulative and
// monotonic on a connection, so a small ordered slice is sufficient and avoids
// the two per-client maps' allocation churn at 100K connections.
// monoNow reads the same kernel clock the server stamps into ACK payloads.
func monoNow() int64 { return monotime.Now() }

type ackRecord struct {
	seq      uint64
	digest   uint64
	intended int64 // CLOCK_MONOTONIC ns
	sent     int64 // 0 until the write syscall returns
}

type client struct {
	idx          int
	m            *Metrics
	cfg          *Config
	startTraffic <-chan struct{}
	ep           *epClient

	conn         net.Conn
	session      uint64
	cookie       uint64
	clientCookie uint64
	interval     time.Duration
	payload      int
	buildFirst   string
	buildLast    string
	pidFirst     uint32
	pidLast      uint32
	localAddr    netip.AddrPort
	remoteAddr   netip.AddrPort

	writeMu            sync.Mutex
	writeDeadlineUntil time.Time
	mu                 sync.Mutex
	nextSend           uint64
	sent               int64
	sentDigest         uint64
	inflight           []ackRecord
	ackedSeq           uint64
	ackedDigest        uint64
	ackValid           bool

	// Reused frame storage. Only the writer touches payloadBuf/frameBuf; only
	// the read loop touches readBuf/ackPayload/ackFrame.
	readBuf    []byte
	payloadBuf []byte
	frameBuf   []byte
	ackPayload []byte
	ackFrame   []byte

	window           clientWindow
	expectedServer   uint64
	lastServerDataAt int64
	serverDigest     uint64
	migrations       int
	endSeen          atomic.Bool
	done             chan struct{}
	writerDone       chan struct{}
	readerDone       chan struct{}
	stopSend         <-chan struct{}
	closing          *atomic.Bool
	finishOnce       sync.Once
	err              string
	clean            bool
}

func Run(cfg Config) error {
	cfg.defaults()
	cfg.Epoll = os.Getenv("CONTINUUM_LOADGEN_EPOLL") == "1"
	cfg.RemoteClock = os.Getenv("CONTINUUM_REMOTE_CLOCK") == "1"
	if cfg.Epoll && (os.Getenv("CONTINUUM_DEFER_TRAFFIC") != "1" || os.Getenv("CONTINUUM_COORDINATED_DRAIN") != "1") {
		return errors.New("epoll verifier requires coordinated traffic and drain")
	}
	m := newMetrics()
	stopSend := make(chan struct{})
	startTraffic := make(chan struct{})
	var armOnce sync.Once
	if os.Getenv("CONTINUUM_DEFER_TRAFFIC") != "1" {
		armOnce.Do(func() { close(startTraffic) })
	}
	var stopOnce sync.Once
	var closing atomic.Bool
	var stopRequested atomic.Bool
	var abortCh = make(chan struct{})

	driver := &driver{
		cfg: cfg, m: m,
		startTraffic:  startTraffic,
		stopSend:      stopSend,
		stopOnce:      &stopOnce,
		closing:       &closing,
		stopRequested: &stopRequested,
		abortCh:       abortCh,
	}

	ln, err := net.Listen("tcp", cfg.AdminAddr)
	if err != nil {
		return fmt.Errorf("loadgen admin listen: %w", err)
	}
	mux := http.NewServeMux()
	mux.HandleFunc("/stats", driver.handleStats)
	mux.HandleFunc("/ping", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = fmt.Fprintf(w, `{"build":%q,"established":%d,"sent":%d,"acked":%d,"received":%d,"finished":%d,"clean":%d,"violations":%d}`,
			cfg.Build, m.Established.Load(), m.ClientSent.Load(), m.ClientFramesAcked.Load(), m.ServerFrames.Load(),
			m.Finished.Load(), m.CleanEnds.Load(),
			m.ConnectFailed.Load()+m.HandshakeFail.Load()+m.ReadErrors.Load()+m.WriteErrors.Load())
	})
	mux.HandleFunc("/stop-sending", driver.handleStopSending)
	mux.HandleFunc("/drain-ready", func(w http.ResponseWriter, r *http.Request) {
		state := driver.drainState.Load()
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{"ready": state == 1, "failed": state == 2, "pending": m.ClientSent.Load() - m.ClientFramesAcked.Load()})
	})
	mux.HandleFunc("/arm-traffic", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			http.Error(w, "POST required", http.StatusMethodNotAllowed)
			return
		}
		if m.Established.Load() != int64(cfg.Conns) {
			http.Error(w, "not established", http.StatusConflict)
			return
		}
		armOnce.Do(func() { close(startTraffic) })
		w.WriteHeader(http.StatusOK)
	})
	mux.HandleFunc("/abort", driver.handleAbort)
	mux.HandleFunc("/window/start", driver.handleWindowStart)
	mux.HandleFunc("/measure-window", driver.handleMeasureWindow)
	mux.HandleFunc("/window/stop", driver.handleWindowStop)
	mux.HandleFunc("/runtime", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(telemetry.RuntimeSnapshot())
	})
	mux.HandleFunc("/debug/loop", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		out := map[string]any{"trace_enabled": false}
		if l := driver.loop.Load(); l != nil {
			out["trace_enabled"] = l.tr != nil
			out["read_ready_len"] = len(l.readReady)
			out["write_ready_len"] = len(l.writeReady)
			out["queued_bytes"] = l.queued
			out["pending_data"] = l.pendingData
			out["active_clients"] = len(l.clients)
			if l.tr != nil {
				out["trace"] = l.tr.snapshot()
			}
		}
		_ = json.NewEncoder(w).Encode(out)
	})
	mux.HandleFunc("/debug/socket-sample", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		l := driver.loop.Load()
		if l == nil {
			http.Error(w, "no epoll loop", http.StatusServiceUnavailable)
			return
		}
		n := 256
		if v := r.URL.Query().Get("n"); v != "" {
			if x, err := strconv.Atoi(v); err == nil && x > 0 {
				n = min(x, 4096)
			}
		}
		_ = json.NewEncoder(w).Encode(l.sampleClientSockets(n))
	})
	mux.HandleFunc("/debug/pprof/", pprof.Index)
	mux.HandleFunc("/debug/pprof/cmdline", pprof.Cmdline)
	mux.HandleFunc("/debug/pprof/profile", pprof.Profile)
	mux.HandleFunc("/debug/pprof/symbol", pprof.Symbol)
	mux.HandleFunc("/debug/pprof/trace", pprof.Trace)
	mux.HandleFunc("/health", func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte(`{"ok":true}`))
	})
	srv := &http.Server{Handler: mux, ReadHeaderTimeout: 3 * time.Second}
	go func() { _ = srv.Serve(ln) }()
	defer srv.Close()

	clients := make([]*client, cfg.Conns)
	if err := driver.establish(clients); err != nil {
		driver.finish(clients, &closing, true)
		res := driver.result(clients, fmt.Sprintf("establishment failed: %v", err))
		driver.writeOutputs(res, clients)
		return err
	}

	fmt.Fprintf(os.Stderr, "loadgen: established=%d\n", m.Established.Load())
	if cfg.StopAfter > 0 {
		go func() {
			select {
			case <-time.After(cfg.StopAfter):
				driver.requestStop()
			case <-abortCh:
			}
		}()
	}
	if cfg.Epoll {
		err := driver.runEpoll(clients)
		res := driver.result(clients, "")
		driver.writeOutputs(res, clients)
		if err != nil {
			return err
		}
		if res.Violations != 0 || res.CleanEnds != int64(cfg.Conns) {
			return fmt.Errorf("epoll verification failed: violations=%d clean=%d/%d", res.Violations, res.CleanEnds, cfg.Conns)
		}
		return nil
	}
	// Wait for an external stop-sending request (bench) or duration expiry.
	<-stopSend
	stopRequested.Store(true)
	fmt.Fprintf(os.Stderr, "loadgen: stop-sending requested; waiting for writers\n")

	// Every writer stops at a frame boundary and closes writerDone only after
	// its last successful write is accounted for. Waiting here closes the
	// race between a final write and drain's END frame. A skipped wait would
	// let a writer send a frame after the server started draining, which makes
	// END arrive before its ACK; that is a harness fault, so it is reported
	// instead of hidden.
	var teardownErr error
	writerTimer := time.NewTimer(60 * time.Second)
	defer writerTimer.Stop()
	writersAlive := 0
waitWriters:
	for _, c := range clients {
		if c == nil || c.writerDone == nil {
			continue
		}
		select {
		case <-c.writerDone:
		case <-writerTimer.C:
			for _, rest := range clients {
				if rest == nil || rest.writerDone == nil {
					continue
				}
				select {
				case <-rest.writerDone:
				default:
					writersAlive++
				}
			}
			break waitWriters
		}
	}
	if writersAlive > 0 {
		teardownErr = fmt.Errorf("%d writer goroutines still running at teardown", writersAlive)
		fmt.Fprintf(os.Stderr, "loadgen: %v\n", teardownErr)
	}
	fmt.Fprintf(os.Stderr, "loadgen: writers stopped; awaiting acknowledgements\n")

	// Wait until every client-origin message has been cumulatively acked
	// before asking the server to drain. Draining with unacknowledged frames
	// would make the server end a stream the client is still writing.
	ackDeadline := time.Now().Add(60 * time.Second)
	pending := int64(0)
	for time.Now().Before(ackDeadline) {
		pending = m.ClientSent.Load() - m.ClientFramesAcked.Load()
		if pending <= 0 {
			break
		}
		time.Sleep(20 * time.Millisecond)
	}
	if pending > 0 {
		teardownErr = fmt.Errorf("%d client frames were still unacknowledged before drain", pending)
		fmt.Fprintf(os.Stderr, "loadgen: %v\n", teardownErr)
	}
	// In a multi-shard benchmark only the controller can drain the server.
	// Each shard advertises its own quiescence; it cannot close other
	// shards' connections while they still have unacknowledged DATA.
	if teardownErr == nil {
		driver.drainState.Store(1)
	} else {
		driver.drainState.Store(2)
	}
	if os.Getenv("CONTINUUM_COORDINATED_DRAIN") != "1" && cfg.ServerAdmin != "" && teardownErr == nil {
		postJSON(cfg.ServerAdmin+"/drain", 5*time.Second)
	}
	fmt.Fprintf(os.Stderr, "loadgen: awaiting final END frames\n")

	// Wait for every connection to deliver a validated END or fail.
	endDeadline := time.Now().Add(cfg.EndTimeout)
	for time.Now().Before(endDeadline) {
		select {
		case <-abortCh:
			goto finish
		default:
		}
		if m.Finished.Load() >= m.Established.Load() {
			break
		}
		time.Sleep(50 * time.Millisecond)
	}
finish:
	closing.Store(true)
	for _, c := range clients {
		if c != nil && c.conn != nil {
			_ = c.conn.Close()
		}
	}
	// Give reader goroutines a moment to record their final state.
	time.Sleep(200 * time.Millisecond)
	res := driver.result(clients, "")
	driver.writeOutputs(res, clients)
	if teardownErr != nil {
		return fmt.Errorf("teardown failed: %w (violations=%d clean=%d/%d)", teardownErr, res.Violations, res.CleanEnds, res.Established)
	}
	if res.Violations > 0 || res.CleanEnds < res.Established {
		return fmt.Errorf("verification failed: violations=%d clean=%d established=%d", res.Violations, res.CleanEnds, res.Established)
	}
	return nil
}

type driver struct {
	cfg           Config
	m             *Metrics
	sourceIPs     []net.IP
	wmu           sync.Mutex
	lastWindow    *telemetry.HistogramView
	startTraffic  <-chan struct{}
	drainState    atomic.Uint32
	stopSend      chan struct{}
	stopOnce      *sync.Once
	closing       *atomic.Bool
	stopRequested *atomic.Bool
	abortCh       chan struct{}
	loop          atomic.Pointer[epLoop]
}

func (d *driver) requestStop() {
	d.stopOnce.Do(func() { close(d.stopSend) })
}

func (d *driver) establish(clients []*client) error {
	d.sourceIPs = parseSourceIPs(d.cfg.SourceIPs)
	if len(d.sourceIPs) != len(d.cfg.SourceIPs) {
		return errors.New("invalid source address")
	}
	type job struct{ idx int }
	jobs := make(chan job)
	var wg sync.WaitGroup
	workers := 256
	if d.cfg.Conns < workers {
		workers = d.cfg.Conns
	}
	var fatal atomic.Bool
	for w := 0; w < workers; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for j := range jobs {
				c := d.connectOne(j.idx)
				clients[j.idx] = c
				if c.clean {
					d.m.Established.Add(1)
					d.m.Handshaken.Add(1)
				} else {
					fatal.Store(true)
				}
			}
		}()
	}
	interval := time.Duration(float64(time.Second) / float64(d.cfg.ConnectRate))
	start := time.Now()
	for i := 0; i < d.cfg.Conns; i++ {
		// No reconnect/replacement is allowed: an irreversible failure
		// makes this run invalid. Stop issuing additional connection jobs.
		if fatal.Load() {
			break
		}
		if interval > 0 {
			want := start.Add(time.Duration(i) * interval)
			if wait := time.Until(want); wait > 0 {
				time.Sleep(wait)
			}
		}
		jobs <- job{idx: i}
	}
	close(jobs)
	wg.Wait()
	if fatal.Load() || d.m.Established.Load() != int64(d.cfg.Conns) {
		return fmt.Errorf("only %d/%d connections established", d.m.Established.Load(), d.cfg.Conns)
	}
	return nil
}

func parseSourceIPs(in []string) []net.IP {
	var out []net.IP
	for _, s := range in {
		ip := net.ParseIP(s)
		if ip != nil {
			out = append(out, ip)
		}
	}
	return out
}

func (d *driver) connectOne(idx int) *client {
	c := &client{
		idx: idx, m: d.m, cfg: &d.cfg,
		startTraffic: d.startTraffic,
		done:         make(chan struct{}),
		stopSend:     d.stopSend,
		closing:      d.closing,
	}
	if !d.cfg.Epoll {
		c.writerDone = make(chan struct{})
		c.readerDone = make(chan struct{})
	}
	d.m.Attempted.Add(1)
	src := d.sourceIPs
	dialer := net.Dialer{Timeout: d.cfg.ConnectTimeout}
	if len(src) > 0 {
		ip := src[idx%len(src)]
		dialer.LocalAddr = &net.TCPAddr{IP: ip}
		// Defer ephemeral-port selection until connect, when the kernel
		// knows the complete tuple. This avoids premature bind allocation.
		if ip.To4() != nil {
			dialer.Control = bindAddressNoPort
		}
	}
	t0 := time.Now()
	conn, err := dialer.Dial("tcp", d.cfg.Addr)
	d.m.ConnectTime.Observe(time.Since(t0).Nanoseconds())
	if err != nil {
		d.m.ConnectFailed.Add(1)
		c.err = "connect: " + err.Error()
		d.m.err("conn %d: %v", idx, err)
		return c
	}
	d.m.Connected.Add(1)
	c.conn = conn
	c.localAddr = tcpEndpoint(conn.LocalAddr())
	c.remoteAddr = tcpEndpoint(conn.RemoteAddr())
	if tc, ok := conn.(*net.TCPConn); ok {
		_ = tc.SetNoDelay(true)
	}
	cookie, err := socketCookie(conn)
	if err == nil {
		c.clientCookie = cookie
	}

	var id [16]byte
	_, _ = rand.Read(id[:])
	helloPayload := cp.EncodeHello(id, d.cfg.Build)
	hello := cp.EncodeFrame(nil, cp.TypeHello, 0, 0, helloPayload)
	deadline := time.Now().Add(d.cfg.ConnectTimeout)
	_ = conn.SetDeadline(deadline)
	if _, err := conn.Write(hello); err != nil {
		c.err = "hello write: " + err.Error()
		d.m.HandshakeFail.Add(1)
		_ = conn.Close()
		return c
	}
	hs := time.Now()
	br := &countingReader{r: conn}
	// The reader wrapper is used only for handshake parsing; after WELCOME the
	// client's strict parser takes over on the same stream.
	for {
		h, payload, err := cp.ReadFrame(br)
		if err != nil {
			c.err = "handshake read: " + err.Error()
			d.m.HandshakeFail.Add(1)
			d.m.err("conn %d handshake read: %v", idx, err)
			_ = conn.Close()
			return c
		}
		if h.Type == cp.TypeError {
			c.err = "server error: " + string(payload)
			d.m.HandshakeFail.Add(1)
			_ = conn.Close()
			return c
		}
		if h.Type != cp.TypeWelcome {
			c.err = fmt.Sprintf("handshake: unexpected frame type %d", h.Type)
			d.m.HandshakeFail.Add(1)
			_ = conn.Close()
			return c
		}
		w, err := cp.DecodeWelcome(payload)
		if err != nil {
			c.err = "welcome: " + err.Error()
			d.m.HandshakeFail.Add(1)
			_ = conn.Close()
			return c
		}
		if w.ProtocolVersion != cp.Version {
			c.err = fmt.Sprintf("welcome: protocol %d", w.ProtocolVersion)
			d.m.HandshakeFail.Add(1)
			_ = conn.Close()
			return c
		}
		if int(w.PayloadBytes) != d.cfg.Payload {
			c.err = fmt.Sprintf("welcome: payload %d want %d", w.PayloadBytes, d.cfg.Payload)
			d.m.HandshakeFail.Add(1)
			_ = conn.Close()
			return c
		}
		c.session = w.SessionID
		c.cookie = w.ServerCookie
		c.interval = time.Duration(w.IntervalNanos)
		if c.interval <= 0 {
			c.interval = time.Second
		}
		c.payload = int(w.PayloadBytes)
		readBufSize := c.payload
		if readBufSize < 256 {
			readBufSize = 256 // control payloads must fit regardless of DATA size
		}
		if !d.cfg.Epoll {
			c.readBuf = make([]byte, readBufSize)
			c.payloadBuf = make([]byte, c.payload)
			c.frameBuf = make([]byte, 0, cp.HeaderSize+c.payload)
			// Client-to-server ACKs share the 32-byte shape; the timestamp fields
			// are only populated in the server-to-client direction.
			c.ackPayload = make([]byte, 32)
			c.ackFrame = make([]byte, 0, cp.HeaderSize+32)
		}
		c.buildFirst, c.buildLast = w.Build, w.Build
		c.pidFirst, c.pidLast = w.PID, w.PID
		c.sentDigest = cp.InitialDigest()
		c.serverDigest = cp.InitialDigest()
		c.clean = true
		d.m.HandshakeTime.Observe(time.Since(hs).Nanoseconds())
		d.m.noteBuild(w.Build, w.PID)
		break
	}
	_ = conn.SetDeadline(time.Time{})
	if d.cfg.Epoll {
		fd, err := takeTCPFD(conn)
		if err != nil {
			c.clean = false
			c.err = err.Error()
			d.m.HandshakeFail.Add(1)
			_ = conn.Close()
			return c
		}
		c.conn = nil
		c.ep = &epClient{c: c, fd: fd, timerIndex: -1}
		return c
	}
	go c.readLoop()
	go c.writeLoop()
	return c
}

// countingReader is a thin io.Reader; handshake reads are followed by the
// strict parser on the same conn, so any bytes read ahead would be a bug. We
// keep it buffered only because ReadFrame does exact-length reads.
type countingReader struct{ r io.Reader }

func (c *countingReader) Read(p []byte) (int, error) { return c.r.Read(p) }

func bindAddressNoPort(network, address string, raw syscall.RawConn) error {
	if network != "tcp4" {
		return nil
	}
	var sockErr error
	if err := raw.Control(func(fd uintptr) {
		sockErr = unix.SetsockoptInt(int(fd), unix.IPPROTO_IP, unix.IP_BIND_ADDRESS_NO_PORT, 1)
	}); err != nil {
		return err
	}
	return sockErr
}

func socketCookie(conn net.Conn) (uint64, error) {
	tc, ok := conn.(*net.TCPConn)
	if !ok {
		return 0, errors.New("not a TCPConn")
	}
	raw, err := tc.SyscallConn()
	if err != nil {
		return 0, err
	}
	var cookie uint64
	var serr error
	if err := raw.Control(func(fd uintptr) {
		cookie, serr = unix.GetsockoptUint64(int(fd), unix.SOL_SOCKET, 57)
	}); err != nil {
		return 0, err
	}
	return cookie, serr
}

func (c *client) writeFrame(frame []byte) error {
	if c.ep != nil {
		return c.ep.send(frame)
	}
	c.writeMu.Lock()
	defer c.writeMu.Unlock()
	if c.cfg.SendTimeout > 0 {
		now := time.Now()
		if now.After(c.writeDeadlineUntil) {
			// A monotonic deadline shared by both writers. Refresh is cheap
			// (twice per minute per connection) and still bounds a stalled
			// write; changing it per frame would create a runtime timer for
			// every message.
			_ = c.conn.SetWriteDeadline(now.Add(2 * time.Minute))
			c.writeDeadlineUntil = now.Add(30 * time.Second)
		}
	}
	_, err := c.conn.Write(frame)
	return err
}

func (c *client) writeLoop() {
	defer close(c.writerDone)
	if c.startTraffic != nil {
		select {
		case <-c.startTraffic:
		case <-c.stopSend:
			return
		case <-c.done:
			return
		}
	}
	interval := c.interval
	// Use an independently mixed phase so consecutive IDs do not create
	// synchronized send bursts. Preserve the original slot on lateness.
	x := c.session ^ 0x6a09e667f3bcc909
	x = (x ^ (x >> 30)) * 0xbf58476d1ce4e5b9
	x = (x ^ (x >> 27)) * 0x94d049bb133111eb
	x ^= x >> 31
	phase := time.Duration(x % uint64(interval))
	next := time.Now().Add(phase)
	c.window.origin = monoNow() + time.Until(next).Nanoseconds()
	timer := time.NewTimer(time.Hour)
	if !timer.Stop() {
		<-timer.C
	}
	defer timer.Stop()
	defer func() {
		if r := recover(); r != nil {
			c.fail(fmt.Errorf("writer panic: %v", r))
		}
	}()
	for {
		wait := time.Until(next)
		if wait > 0 {
			timer.Reset(wait)
			select {
			case <-timer.C:
			case <-c.done:
				timer.Stop()
				return
			case <-c.stopSend:
				timer.Stop()
				return
			}
		}
		select {
		case <-c.done:
			return
		default:
		}
		select {
		case <-c.stopSend:
			return
		default:
		}

		now := time.Now()
		lag := now.Sub(next)
		nowMono := monoNow()
		intended := nowMono - lag.Nanoseconds()
		c.m.ScheduleLag.Observe(lag.Nanoseconds())
		seq := c.nextSend
		cp.FillPayload(c.payloadBuf, c.session, cp.DirClientToServer, seq)
		frame := cp.EncodeFrame(c.frameBuf[:0], cp.TypeData, c.session, seq, c.payloadBuf)

		// Register the expected digest before the write so a very fast ACK
		// cannot race ahead of the bookkeeping. The record's sent timestamp is
		// filled after the write completes, separating syscall time from
		// server/transport time.
		c.mu.Lock()
		// Bound queued acknowledgement metadata before allocating. A missed
		// offered slot is explicitly counted, not silently sent later.
		if len(c.inflight) >= 64 {
			c.mu.Unlock()
			now := time.Now()
			missed := int64(now.Sub(next)/interval) + 1
			if missed < 1 {
				missed = 1
			}
			c.m.MissedSchedules.Add(missed)
			next = next.Add(time.Duration(missed) * interval)
			continue
		}
		c.sentDigest = cp.DigestStep(c.sentDigest, seq, c.payloadBuf)
		c.inflight = append(c.inflight, ackRecord{seq: seq, digest: c.sentDigest, intended: intended})
		c.mu.Unlock()

		w0 := monoNow()
		err := c.writeFrame(frame)
		w1 := monoNow()
		c.m.WriteLatency.Observe(w1 - w0)

		c.mu.Lock()
		if n := len(c.inflight); n > 0 {
			for i := n - 1; i >= 0 && i >= n-8; i-- {
				if c.inflight[i].seq == seq && c.inflight[i].sent == 0 {
					c.inflight[i].sent = w1
					break
				}
			}
		}
		if err == nil {
			c.sent++
			c.nextSend++
			c.recordWindowSend(intended, w1)
		}
		c.mu.Unlock()
		if err != nil {
			if c.closing != nil && c.closing.Load() {
				c.finish(nil, false)
				return
			}
			c.fail(fmt.Errorf("data write: %w", err))
			return
		}
		c.m.ClientSent.Add(1)

		// Advance to the first slot that is still in the future, preserving
		// this connection's phase. Resetting to now+interval would synchronize
		// every late connection into a single catch-up burst.
		next = next.Add(interval)
		if behind := now.Sub(next); behind >= interval {
			skip := int64(behind/interval) + 1
			c.m.MissedSchedules.Add(skip)
			next = next.Add(time.Duration(skip) * interval)
		}
	}
}

func (c *client) readLoop() {
	defer close(c.readerDone)
	defer func() {
		if r := recover(); r != nil {
			c.fail(fmt.Errorf("reader panic: %v", r))
		}
	}()
	// Handshake parsing is complete. A small bounded read-ahead buffer
	// amortizes header/body reads without changing the independent verifier.
	// In particular, a 156-byte DATA plus 60-byte ACK fit in one read.
	reader := bufio.NewReaderSize(c.conn, 512)
	for {
		h, payload, err := cp.ReadFrameInto(reader, c.readBuf)
		if err != nil {
			if c.closing != nil && c.closing.Load() {
				c.finish(nil, false)
				return
			}
			if c.endSeen.Load() && errors.Is(err, io.EOF) {
				c.finish(nil, true)
				return
			}
			if errors.Is(err, io.EOF) {
				c.m.EOFBeforeEnd.Add(1)
			}
			if errors.Is(err, unix.ECONNRESET) {
				c.m.Resets.Add(1)
			}
			if c.m != nil && c.cfg != nil {
				if ne, ok := err.(net.Error); ok && ne.Timeout() {
					c.m.Timeouts.Add(1)
				}
			}
			if errors.Is(err, cp.ErrChecksum) {
				c.m.ServerChecksum.Add(1)
			}
			c.fail(fmt.Errorf("read: %w", err))
			return
		}
		if !c.handleFrame(h, payload, monoNow()) {
			return
		}
	}
}

// Both transports use the same independent semantic verifier.
func (c *client) handleFrame(h cp.Header, payload []byte, readAt int64) bool {
	if h.SessionID != c.session {
		c.m.ProtocolErrors.Add(1)
		c.fail(cp.ErrSession)
		return false
	}
	if c.endSeen.Load() {
		c.m.UnexpectedFrame.Add(1)
		c.fail(errors.New("frame after validated END"))
		return false
	}
	switch h.Type {
	case cp.TypeData:
		if h.Sequence != c.expectedServer {
			if h.Sequence < c.expectedServer {
				c.m.ServerSeqErrors.Add(1)
				c.fail(fmt.Errorf("%w: duplicate/old data seq %d expected %d", cp.ErrSequence, h.Sequence, c.expectedServer))
				return false
			}
			c.m.ServerSeqErrors.Add(1)
			c.fail(fmt.Errorf("%w: gap seq %d expected %d", cp.ErrSequence, h.Sequence, c.expectedServer))
			return false
		}
		if len(payload) != c.payload {
			c.m.ServerSize.Add(1)
			c.fail(fmt.Errorf("data size %d want %d", len(payload), c.payload))
			return false
		}
		// Validate the pattern and fold the digest in one pass. A mismatch
		// leaves the digest unchanged, matching CheckPayload + DigestStep.
		digest, ok := cp.CheckPayloadAndDigest(c.serverDigest, payload, c.session, cp.DirServerToClient, h.Sequence)
		if !ok {
			c.m.ServerPattern.Add(1)
			c.fail(cp.ErrPayload)
			return false
		}
		c.serverDigest = digest
		c.expectedServer++
		c.recordWindowReceive(readAt)
		if c.lastServerDataAt > 0 {
			c.m.ServerGap.Observe(readAt - c.lastServerDataAt)
		}
		c.lastServerDataAt = readAt
		c.m.ServerFrames.Add(1)
		binary.LittleEndian.PutUint64(c.ackPayload[0:8], h.Sequence)
		binary.LittleEndian.PutUint64(c.ackPayload[8:16], c.serverDigest)
		frame := cp.EncodeFrame(c.ackFrame[:0], cp.TypeAck, c.session, 0, c.ackPayload)
		if err := c.writeFrame(frame); err != nil {
			if c.closing != nil && c.closing.Load() {
				c.finish(nil, false)
				return false
			}
			c.fail(fmt.Errorf("ack write: %w", err))
			return false
		}
	case cp.TypeAck:
		a, err := cp.DecodeAck(payload)
		if err != nil {
			c.m.ProtocolErrors.Add(1)
			c.fail(err)
			return false
		}
		c.mu.Lock()
		if c.ackValid && a.Sequence <= c.ackedSeq {
			c.mu.Unlock()
			c.m.DuplicateAcks.Add(1)
			return true
		}
		idx := -1
		for i := range c.inflight {
			if c.inflight[i].seq == a.Sequence {
				idx = i
				break
			}
		}
		if idx < 0 {
			c.mu.Unlock()
			c.m.AckSeqErrors.Add(1)
			c.fail(fmt.Errorf("%w: ack for unsent seq %d", cp.ErrSequence, a.Sequence))
			return false
		}
		rec := c.inflight[idx]
		if rec.digest != a.Digest {
			c.mu.Unlock()
			c.m.AckDigestFails.Add(1)
			c.fail(fmt.Errorf("%w: ack seq %d", cp.ErrDigest, a.Sequence))
			return false
		}
		newly := int64(idx + 1)
		window := c.m.windowAck.Load()
		// A cumulative ACK completes every outstanding frame through its
		// sequence, so count every frame's latency, including the oldest.
		measurement := c.m.measurement.Load()
		for _, acknowledged := range c.inflight[:idx+1] {
			if measurement != nil && measurement.contains(acknowledged.intended) && measurement.contains(readAt) {
				c.window.acked++
			}
			lat := readAt - acknowledged.intended
			c.m.AckLatency.Observe(lat)
			if window != nil {
				window.Observe(lat)
			}
			if acknowledged.sent == 0 {
				c.m.AckSendTimeRace.Add(1)
			} else {
				c.m.AckFromWrite.Observe(readAt - acknowledged.sent)
			}
		}
		// Keep the allocated capacity instead of losing a slot on each ACK.
		remaining := copy(c.inflight, c.inflight[idx+1:])
		c.inflight = c.inflight[:remaining]
		c.ackedSeq = a.Sequence
		c.ackedDigest = a.Digest
		c.ackValid = true
		c.mu.Unlock()
		c.m.ClientFramesAcked.Add(newly)
		serverProc := a.AckMonoNs - a.RecvMonoNs
		upstream := a.RecvMonoNs - rec.sent
		downstream := readAt - a.AckMonoNs
		if serverProc < 0 {
			c.m.ServerProcNeg.Add(1)
		}
		if c.cfg != nil && c.cfg.RemoteClock {
			// Server processing is within one clock domain. End-to-end ACK
			// latency is measured on the client, but one-way clock subtraction
			// between distinct machines is not valid.
			if serverProc >= 0 {
				c.m.ServerProc.Observe(serverProc)
			}
		} else {
			if downstream < 0 {
				c.m.DownstreamNeg.Add(1)
			}
			if rec.sent != 0 && serverProc >= 0 && downstream >= 0 {
				c.m.ServerProc.Observe(serverProc)
				c.m.Downstream.Observe(downstream)
				if upstream >= 0 {
					c.m.Upstream.Observe(upstream)
				} else {
					// The server observed the frame before this goroutine
					// resumed after the write syscall. The post-write stamp is
					// simply later than the receive event; this is scheduling
					// interleaving, not a clock disagreement.
					c.m.LateWriteStamp.Add(1)
				}
			} else if rec.sent != 0 {
				c.m.ClockAnomalies.Add(1)
			}
		}
		c.m.AckProcess.Observe(monoNow() - readAt)
	case cp.TypeMigrated:
		mg, err := cp.DecodeMigrated(payload)
		if err != nil {
			c.m.ProtocolErrors.Add(1)
			c.fail(err)
			return false
		}
		c.m.MigratedMarkers.Add(1)
		if c.migrations == 0 {
			c.m.ClientsMigrated.Add(1)
		}
		c.migrations++
		if mg.ServerCookie != c.cookie {
			c.m.CookieChanges.Add(1)
			c.fail(fmt.Errorf("server SO_COOKIE changed across migration: %d -> %d", c.cookie, mg.ServerCookie))
			return false
		}
		if !c.sameEndpoint() {
			c.m.EndpointChanges.Add(1)
			c.fail(errors.New("client endpoint changed across migration"))
			return false
		}
		c.buildLast = mg.Build
		c.pidLast = mg.PID
		c.m.noteBuild(mg.Build, mg.PID)
	case cp.TypeEnd:
		end, err := cp.DecodeEnd(payload)
		if err != nil {
			c.m.ProtocolErrors.Add(1)
			c.fail(err)
			return false
		}
		if end.NextSequence != c.expectedServer || end.Digest != c.serverDigest ||
			end.Frames != c.expectedServer || end.Bytes != c.expectedServer*uint64(c.payload) {
			c.m.EndMismatch.Add(1)
			c.fail(fmt.Errorf("end mismatch next=%d/%d digest=%x/%x frames=%d/%d bytes=%d/%d",
				end.NextSequence, c.expectedServer, end.Digest, c.serverDigest,
				end.Frames, c.expectedServer, end.Bytes, c.expectedServer*uint64(c.payload)))
			return false
		}
		if !c.checkFinalAcks() {
			return false
		}
		c.endSeen.Store(true)
		if c.ep != nil {
			c.ep.endPending = true
			if err := c.ep.finishWrite(); err != nil {
				c.fail(err)
				return false
			}
			return true
		}
		tc, ok := c.conn.(*net.TCPConn)
		if !ok {
			c.fail(errors.New("expected TCP for final half-close"))
			return false
		}
		if err := tc.CloseWrite(); err != nil {
			c.fail(err)
			return false
		}
		return true
	case cp.TypeWelcome:
		c.m.UnexpectedFrame.Add(1)
		c.fail(errors.New("unexpected second welcome"))
		return false
	case cp.TypeError:
		c.m.ProtocolErrors.Add(1)
		c.fail(fmt.Errorf("server error frame: %s", string(payload)))
		return false
	default:
		c.m.UnexpectedFrame.Add(1)
		c.fail(fmt.Errorf("unexpected frame type %d", h.Type))
		return false
	}
	return true
}

func tcpEndpoint(addr net.Addr) netip.AddrPort {
	tc, ok := addr.(*net.TCPAddr)
	if !ok || tc == nil {
		return netip.AddrPort{}
	}
	ap := tc.AddrPort()
	return netip.AddrPortFrom(ap.Addr().Unmap(), ap.Port())
}

func (c *client) sameEndpoint() bool {
	if c.ep != nil {
		return c.ep.sameIdentity()
	}
	return c.localAddr.IsValid() && c.remoteAddr.IsValid() &&
		tcpEndpoint(c.conn.LocalAddr()) == c.localAddr && tcpEndpoint(c.conn.RemoteAddr()) == c.remoteAddr
}

func (c *client) checkFinalAcks() bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.sent == 0 {
		return true
	}
	if !c.ackValid || c.ackedSeq != uint64(c.sent-1) || c.ackedDigest != c.sentDigest {
		c.m.AckUnackedFinal.Add(1)
		// This is a correctness violation but END was otherwise valid. Mark
		// the error path; the final summary counts it.
		c.err = fmt.Sprintf("final ack reconciliation failed: sent=%d acked=%d valid=%v", c.sent, c.ackedSeq, c.ackValid)
		c.clean = false
		c.fail(errors.New(c.err))
		return false
	}
	return true
}

func (c *client) fail(err error) {
	if c.m == nil {
		return
	}
	c.m.ReadErrors.Add(1)
	c.m.err("conn %d: %v", c.idx, err)
	c.finish(err, false)
}

func (c *client) finish(err error, clean bool) {
	c.finishOnce.Do(func() {
		if err != nil {
			if c.err == "" {
				c.err = err.Error()
			}
		}
		if clean {
			c.clean = true
			c.m.CleanEnds.Add(1)
		}
		if c.ep != nil {
			c.ep.close()
		} else if c.conn != nil {
			_ = c.conn.Close()
		}
		close(c.done)
		c.m.Finished.Add(1)
	})
}

type Result struct {
	StartedAt      string                   `json:"started_at"`
	EndedAt        string                   `json:"ended_at"`
	Config         Config                   `json:"config"`
	Counters       map[string]int64         `json:"counters"`
	AckLatency     telemetry.HistogramView  `json:"ack_latency"`
	ScheduleLag    telemetry.HistogramView  `json:"schedule_lag"`
	ServerGap      telemetry.HistogramView  `json:"server_gap"`
	WriteLatency   telemetry.HistogramView  `json:"write_latency"`
	AckTransport   telemetry.HistogramView  `json:"ack_transport"`
	AckProcess     telemetry.HistogramView  `json:"ack_process"`
	AckFromWrite   telemetry.HistogramView  `json:"ack_from_write"`
	Upstream       telemetry.HistogramView  `json:"upstream"`
	Downstream     telemetry.HistogramView  `json:"downstream"`
	ServerProc     telemetry.HistogramView  `json:"server_proc"`
	Runtime        telemetry.Runtime        `json:"runtime"`
	WindowAck      *telemetry.HistogramView `json:"window_ack,omitempty"`
	Connect        telemetry.HistogramView  `json:"connect"`
	Handshake      telemetry.HistogramView  `json:"handshake"`
	Builds         map[string]int64         `json:"builds"`
	PIDs           map[string]int64         `json:"pids"`
	Errors         []string                 `json:"errors"`
	Violations     int64                    `json:"violations"`
	CleanEnds      int64                    `json:"clean_ends"`
	Progress       ConnectionProgress       `json:"connection_progress"`
	WindowProgress WindowProgress           `json:"window_progress"`
	Established    int64                    `json:"established"`
	StopRequested  bool                     `json:"stop_requested"`
	AckPending     int64                    `json:"ack_pending"`
	Note           string                   `json:"note"`
}

var startedAt = time.Now()

func (d *driver) result(clients []*client, note string) Result {
	m := d.m
	m.mu.Lock()
	builds := make(map[string]int64, len(m.builds))
	pids := make(map[string]int64, len(m.pids))
	for k, v := range m.builds {
		builds[k] = v
	}
	for k, v := range m.pids {
		pids[k] = v
	}
	errs := append([]string(nil), m.errs...)
	m.mu.Unlock()

	violations := m.ConnectFailed.Load() + m.HandshakeFail.Load() + m.ReadErrors.Load() + m.WriteErrors.Load() +
		m.ServerSeqErrors.Load() + m.ServerChecksum.Load() + m.ServerPattern.Load() + m.ServerSize.Load() +
		m.AckDigestFails.Load() + m.AckSeqErrors.Load() + m.AckUnackedFinal.Load() + m.EndMismatch.Load() +
		m.UnexpectedFrame.Load() + m.CookieChanges.Load() + m.EndpointChanges.Load()
	c := map[string]int64{
		"attempted":            m.Attempted.Load(),
		"established":          m.Established.Load(),
		"connected":            m.Connected.Load(),
		"connect_failed":       m.ConnectFailed.Load(),
		"handshake_failed":     m.HandshakeFail.Load(),
		"finished":             m.Finished.Load(),
		"clean_ends":           m.CleanEnds.Load(),
		"reconnects":           m.Reconnects.Load(),
		"eof_before_end":       m.EOFBeforeEnd.Load(),
		"resets":               m.Resets.Load(),
		"timeouts":             m.Timeouts.Load(),
		"write_errors":         m.WriteErrors.Load(),
		"read_errors":          m.ReadErrors.Load(),
		"protocol_errors":      m.ProtocolErrors.Load(),
		"client_frames_sent":   m.ClientSent.Load(),
		"client_frames_acked":  m.ClientFramesAcked.Load(),
		"ack_digest_failures":  m.AckDigestFails.Load(),
		"ack_seq_errors":       m.AckSeqErrors.Load(),
		"ack_unacked_final":    m.AckUnackedFinal.Load(),
		"duplicate_acks":       m.DuplicateAcks.Load(),
		"server_frames":        m.ServerFrames.Load(),
		"server_seq_errors":    m.ServerSeqErrors.Load(),
		"server_checksum":      m.ServerChecksum.Load(),
		"server_pattern":       m.ServerPattern.Load(),
		"server_size":          m.ServerSize.Load(),
		"end_mismatch":         m.EndMismatch.Load(),
		"unexpected_frames":    m.UnexpectedFrame.Load(),
		"migrated_markers":     m.MigratedMarkers.Load(),
		"clients_migrated":     m.ClientsMigrated.Load(),
		"cookie_changes":       m.CookieChanges.Load(),
		"endpoint_changes":     m.EndpointChanges.Load(),
		"missed_schedules":     m.MissedSchedules.Load(),
		"ack_send_time_race":   m.AckSendTimeRace.Load(),
		"clock_anomalies":      m.ClockAnomalies.Load(),
		"late_write_stamp":     m.LateWriteStamp.Load(),
		"upstream_negative":    m.UpstreamNeg.Load(),
		"server_proc_negative": m.ServerProcNeg.Load(),
		"downstream_negative":  m.DownstreamNeg.Load(),
	}
	var windowView *telemetry.HistogramView
	if h := m.windowAck.Load(); h != nil {
		v := h.Snapshot()
		windowView = &v
	}
	d.wmu.Lock()
	if d.lastWindow != nil {
		v := *d.lastWindow
		windowView = &v
	}
	d.wmu.Unlock()
	return Result{
		StartedAt:    startedAt.UTC().Format(time.RFC3339Nano),
		EndedAt:      time.Now().UTC().Format(time.RFC3339Nano),
		Config:       d.cfg,
		Counters:     c,
		AckLatency:   m.AckLatency.Snapshot(),
		ScheduleLag:  m.ScheduleLag.Snapshot(),
		ServerGap:    m.ServerGap.Snapshot(),
		WriteLatency: m.WriteLatency.Snapshot(),
		AckTransport: m.AckTransport.Snapshot(),
		AckProcess:   m.AckProcess.Snapshot(),
		AckFromWrite: m.AckFromWrite.Snapshot(),
		Upstream:     m.Upstream.Snapshot(),
		Downstream:   m.Downstream.Snapshot(),
		ServerProc:   m.ServerProc.Snapshot(),
		Runtime:      telemetry.RuntimeSnapshot(),
		WindowAck:    windowView,
		Connect:      m.ConnectTime.Snapshot(),
		Handshake:    m.HandshakeTime.Snapshot(),
		Builds:       builds, PIDs: pids, Errors: errs,
		Violations:     violations,
		CleanEnds:      m.CleanEnds.Load(),
		Progress:       summarizeConnections(clients),
		WindowProgress: summarizeWindow(clients, m.measurement.Load()),
		Established:    m.Established.Load(),
		StopRequested:  d.stopRequested.Load(),
		AckPending:     m.ClientSent.Load() - m.ClientFramesAcked.Load(),
		Note:           note,
	}
}

func (d *driver) writeOutputs(res Result, clients []*client) {
	b, _ := json.MarshalIndent(res, "", "  ")
	b = append(b, '\n')
	if d.cfg.JSONPath != "" {
		_ = os.WriteFile(d.cfg.JSONPath, b, 0o644)
	}
	_, _ = os.Stdout.Write(b)
	if d.cfg.CSVPath != "" {
		f, err := os.Create(d.cfg.CSVPath)
		if err == nil {
			w := csv.NewWriter(f)
			_ = w.Write([]string{"idx", "session", "client_cookie", "server_cookie", "established", "sent", "acked", "server_frames", "migrations", "clean", "first_build", "last_build", "first_pid", "last_pid", "error"})
			for i, c := range clients {
				if c == nil {
					_ = w.Write([]string{strconv.Itoa(i), "", "", "", "false", "0", "0", "0", "0", "false", "", "", "", "", "nil client"})
					continue
				}
				c.mu.Lock()
				sent, acked := c.sent, int64(0)
				if c.ackValid {
					acked = int64(c.ackedSeq + 1)
				}
				c.mu.Unlock()
				_ = w.Write([]string{
					strconv.Itoa(c.idx), strconv.FormatUint(c.session, 10), strconv.FormatUint(c.clientCookie, 10), strconv.FormatUint(c.cookie, 10),
					strconv.FormatBool(c.conn != nil || c.ep != nil), strconv.FormatInt(sent, 10), strconv.FormatInt(acked, 10),
					strconv.FormatUint(c.expectedServer, 10), strconv.Itoa(c.migrations), strconv.FormatBool(c.clean),
					c.buildFirst, c.buildLast, strconv.FormatUint(uint64(c.pidFirst), 10), strconv.FormatUint(uint64(c.pidLast), 10), c.err,
				})
			}
			w.Flush()
			f.Close()
		}
	}
	d.m.mu.Lock()
	d.m.errs = append(d.m.errs, "summary: "+fmt.Sprintf("violations=%d clean=%d/%d", res.Violations, res.CleanEnds, res.Established))
	d.m.mu.Unlock()
}

func (d *driver) finish(clients []*client, closing *atomic.Bool, mark bool) {
	closing.Store(true)
	for _, c := range clients {
		if c == nil {
			continue
		}
		if c.ep != nil {
			c.ep.close()
		} else if c.conn != nil {
			_ = c.conn.Close()
		}
	}
}

func (d *driver) handleStats(w http.ResponseWriter, r *http.Request) {
	res := d.result(nil, "")
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(res)
}

func (d *driver) handleStopSending(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "POST required", http.StatusMethodNotAllowed)
		return
	}
	d.requestStop()
	w.Header().Set("Content-Type", "application/json")
	_, _ = w.Write([]byte(`{"stopping":true}`))
}

func (d *driver) handleWindowStart(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "POST required", http.StatusMethodNotAllowed)
		return
	}
	d.m.windowAck.Store(telemetry.NewHistogram("window_ack"))
	w.Header().Set("Content-Type", "application/json")
	_, _ = w.Write([]byte(`{"window":"started"}`))
}

func (d *driver) handleWindowStop(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "POST required", http.StatusMethodNotAllowed)
		return
	}
	h := d.m.windowAck.Swap(nil)
	if h == nil {
		http.Error(w, "no window running", http.StatusConflict)
		return
	}
	v := h.Snapshot()
	d.wmu.Lock()
	d.lastWindow = &v
	d.wmu.Unlock()
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(map[string]any{"window": "stopped", "ack_latency": v})
}

func (d *driver) handleAbort(w http.ResponseWriter, r *http.Request) {
	select {
	case <-d.abortCh:
	default:
		close(d.abortCh)
	}
	d.requestStop()
	w.Header().Set("Content-Type", "application/json")
	_, _ = w.Write([]byte(`{"aborted":true}`))
}

func postJSON(url string, timeout time.Duration) error {
	client := http.Client{Timeout: timeout}
	req, err := http.NewRequest(http.MethodPost, url, bytes.NewReader(nil))
	if err != nil {
		return err
	}
	resp, err := client.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	_, _ = io.Copy(io.Discard, resp.Body)
	return nil
}

// ParseIPList parses a comma-separated source IP list for the CLI.
func ParseIPList(s string) []string {
	if s == "" {
		return nil
	}
	var out []string
	for _, p := range bytes.Split([]byte(s), []byte(",")) {
		if len(bytes.TrimSpace(p)) == 0 {
			continue
		}
		out = append(out, string(bytes.TrimSpace(p)))
	}
	sort.Strings(out)
	return out
}

// ClientIDHex is useful in logs and tests.
func ClientIDHex(id [16]byte) string { return hex.EncodeToString(id[:]) }

var _ = binary.LittleEndian
