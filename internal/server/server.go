// Package server wires the reactor, session, migration and telemetry modules
// into one owner process. The module interface is the process: callers ask it
// to run, drain, or report; they never manage fds or epoll registrations.
package server

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"golang.org/x/sys/unix"

	"github.com/aasheesh/continuum/internal/migration"
	"github.com/aasheesh/continuum/internal/protocol"
	"github.com/aasheesh/continuum/internal/reactor"
	"github.com/aasheesh/continuum/internal/session"
	"github.com/aasheesh/continuum/internal/telemetry"
)

type Config struct {
	ListenAddr  string
	AdminAddr   string
	Reactors    int
	Build       string
	NextBinary  string
	Interval    time.Duration
	PayloadBytes int
	MaxOut      int
	OutHigh     int
	GlobalQueued int64
	Backlog     int
	RCVBuf      int
	SNDBuf      int

	Role     string // "" / "owner" or "join"
	JoinPath string
	Token    string
	FaultDieAt string
	ChildFaultDieAt string
}

func (c *Config) defaults() {
	if c.Reactors <= 0 {
		c.Reactors = 4
	}
	if c.ListenAddr == "" {
		c.ListenAddr = "127.0.0.1:9000"
	}
	if c.AdminAddr == "" {
		c.AdminAddr = "127.0.0.1:9001"
	}
	if c.Interval <= 0 {
		c.Interval = time.Second
	}
	if c.PayloadBytes <= 0 || c.PayloadBytes > protocol.MaxPayload {
		c.PayloadBytes = 128
	}
	if c.MaxOut <= 0 {
		c.MaxOut = 64 << 10
	}
	if c.OutHigh <= 0 || c.OutHigh >= c.MaxOut {
		c.OutHigh = c.MaxOut * 3 / 4
	}
	if c.GlobalQueued <= 0 {
		c.GlobalQueued = 256 << 20
	}
	if c.Backlog <= 0 {
		c.Backlog = 65535
	}
	if c.Role == "" {
		c.Role = "owner"
	}
}

type Server struct {
	cfg      Config
	stats    *telemetry.Server
	reactors []*reactor.Reactor
	acceptor *reactor.Acceptor
	admin    *adminServer
	controlLn *net.UnixListener
	controlPath string
	coordinator *migration.Coordinator

	upgradeMu sync.Mutex
	upgradeActive atomic.Bool
	trafficArmed atomic.Bool
	draining atomic.Bool
	degraded atomic.Bool
	done     chan struct{}
	lastErr  atomic.Value // string
	incarnation uint32
}

func Run(ctx context.Context, cfg Config) error {
	cfg.defaults()
	s := &Server{cfg: cfg, done: make(chan struct{}, 1), incarnation: 1}
	s.lastErr.Store("")
	s.trafficArmed.Store(cfg.Role == "join" || os.Getenv("CONTINUUM_DEFER_TRAFFIC") != "1")
	if cfg.Role == "join" {
		return s.runJoin(ctx)
	}
	return s.runOwner(ctx)
}

func (s *Server) newStats(role string, incarnation uint32) *telemetry.Server {
	st := &telemetry.Server{
		Owner: telemetry.Owner{
			PID:         os.Getpid(),
			Build:       s.cfg.Build,
			Incarnation: incarnation,
			StartedAt:   time.Now().UTC().Format(time.RFC3339Nano),
			Role:        role,
			NextBinary:  s.cfg.NextBinary,
		},
		Handoff: telemetry.NewHistogram("handoff"),
		Batch:   telemetry.NewHistogram("batch"),
		Config: map[string]any{
			"listen":          s.cfg.ListenAddr,
			"admin":           s.cfg.AdminAddr,
			"reactors":        s.cfg.Reactors,
			"interval_ns":     s.cfg.Interval.Nanoseconds(),
			"payload_bytes":   s.cfg.PayloadBytes,
			"max_out":         s.cfg.MaxOut,
			"out_high":        s.cfg.OutHigh,
			"global_queued":   s.cfg.GlobalQueued,
			"backlog":         s.cfg.Backlog,
			"snapshot_version": session.SnapshotVersion,
		},
	}
	st.Reactors = s.reactorViews
	s.stats = st
	return st
}

func (s *Server) reactorViews() []telemetry.ReactorView {
	out := make([]telemetry.ReactorView, 0, len(s.reactors))
	for _, r := range s.reactors {
		v := r.View()
		out = append(out, telemetry.ReactorView{ID: v.ID, Active: v.Active, Ready: v.Ready, Timers: v.Timers})
	}
	return out
}

func (s *Server) makeReactors(incarnation uint32) error {
	s.reactors = make([]*reactor.Reactor, 0, s.cfg.Reactors)
	for i := 0; i < s.cfg.Reactors; i++ {
		rc := reactor.Config{
			ID:              i,
			Build:           s.cfg.Build,
			PID:             uint32(os.Getpid()),
			Incarnation:     incarnation,
			SnapshotVersion: session.SnapshotVersion,
			IntervalNanos:   s.cfg.Interval.Nanoseconds(),
			PayloadBytes:    s.cfg.PayloadBytes,
			MaxOut:          s.cfg.MaxOut,
			OutHigh:         s.cfg.OutHigh,
			GlobalQueuedMax: s.cfg.GlobalQueued,
			DeferTraffic: !s.trafficArmed.Load(),
		}
		r, err := reactor.New(rc, s.stats)
		if err != nil {
			return err
		}
		if err:=r.Start();err!=nil{return fmt.Errorf("start reactor %d: %w",i,err)}
		s.reactors = append(s.reactors, r)
	}
	return nil
}

func (s *Server) runOwner(ctx context.Context) error {
	s.newStats("owner", s.incarnation)
	if err := s.makeReactors(s.incarnation); err != nil {
		return err
	}
	listenFD, err := reactor.ListenTCP(s.cfg.ListenAddr, s.cfg.Backlog)
	if err != nil {
		s.stopReactors()
		return err
	}
	acc, err := reactor.NewAcceptor(listenFD, s.reactors, s.stats, s.cfg.Backlog, s.cfg.RCVBuf, s.cfg.SNDBuf)
	if err != nil {
		_ = closeFD(listenFD)
		s.stopReactors()
		return err
	}
	s.acceptor = acc
	acc.Start()

	s.controlPath = controlPath()
	ln, err := migration.NewControlListener(s.controlPath)
	if err != nil {
		s.shutdown()
		return fmt.Errorf("control listener: %w", err)
	}
	s.controlLn = ln

	if err := s.startAdmin(false); err != nil {
		s.shutdown()
		return err
	}
	fmt.Fprintf(os.Stderr, "continuum: owner pid=%d build=%s listen=%s admin=%s reactors=%d\n",
		os.Getpid(), s.cfg.Build, s.cfg.ListenAddr, s.cfg.AdminAddr, s.cfg.Reactors)

	select {
	case <-ctx.Done():
		s.shutdown()
		return nil
	case <-s.done:
		// Every connection and the listener now belong to the child. Stop
		// local reactor threads and free our admin port before exiting.
		s.admin.close()
		s.stopReactors()
		if s.controlLn != nil {
			s.controlLn.Close()
		}
		return nil
	}
}

func (s *Server) runJoin(ctx context.Context) error {
	if s.cfg.JoinPath == "" {
		return errors.New("join mode requires --join")
	}
	token, err := hex.DecodeString(os.Getenv("CONTINUUM_UPGRADE_TOKEN"))
	if err != nil || len(token) != 32 {
		return errors.New("join mode requires a 32-byte CONTINUUM_UPGRADE_TOKEN")
	}
	ctrl, err := migration.DialControl(s.cfg.JoinPath)
	if err != nil {
		return fmt.Errorf("join: dial parent: %w", err)
	}
	ji := migration.JoinInfo{
		Token:           token,
		PID:             uint32(os.Getpid()),
		ProtocolVersion: protocol.Version,
		SnapshotVersion: session.SnapshotVersion,
		Build:           s.cfg.Build,
	}
	if err := ctrl.Send(migration.MsgJoin, 0, ji.Encode(), nil); err != nil {
		return fmt.Errorf("join: send: %w", err)
	}
	typ, _, payload, fds, err := ctrl.Recv()
	migration.CloseFDs(fds)
	if err != nil {
		return fmt.Errorf("join: receive: %w", err)
	}
	if typ == migration.MsgJoinReject || typ == migration.MsgError {
		return fmt.Errorf("join rejected: %s", string(payload))
	}
	if typ != migration.MsgJoinAccept {
		return fmt.Errorf("join: expected accept, got %d", typ)
	}
	ja, err := migration.DecodeJoinAccept(payload)
	if err != nil {
		return fmt.Errorf("join: decode accept: %w", err)
	}
	if ja.ProtocolVersion != protocol.Version || ja.SnapshotVersion != session.SnapshotVersion {
		return fmt.Errorf("join: incompatible versions protocol=%d snapshot=%d", ja.ProtocolVersion, ja.SnapshotVersion)
	}

	s.cfg.AdminAddr = ja.AdminAddr
	s.cfg.Reactors = int(ja.Reactors)
	s.cfg.Interval = time.Duration(ja.IntervalNanos)
	s.cfg.PayloadBytes = int(ja.PayloadBytes)
	s.cfg.MaxOut = int(ja.MaxOut)
	s.cfg.OutHigh = int(ja.OutHigh)
	s.cfg.Backlog = int(ja.Backlog)
	s.cfg.RCVBuf = int(ja.RCVBuf)
	s.cfg.SNDBuf = int(ja.SNDBuf)
	s.incarnation = ja.Incarnation

	s.newStats("successor", s.incarnation)
	if err := s.makeReactors(s.incarnation); err != nil {
		return err
	}
	s.controlPath = controlPath()
	ln, err := migration.NewControlListener(s.controlPath)
	if err != nil {
		s.stopReactors()
		return fmt.Errorf("successor control listener: %w", err)
	}
	s.controlLn = ln
	fmt.Fprintf(os.Stderr, "continuum: successor pid=%d build=%s incarnation=%d reactors=%d\n",
		os.Getpid(), s.cfg.Build, s.incarnation, s.cfg.Reactors)

	agent := migration.NewAgent(migration.AgentOptions{
		Reactors:   s.reactors,
		Stats:      s.stats,
		MaxOut:     s.cfg.MaxOut,
		Backlog:    s.cfg.Backlog,
		RCVBuf:     s.cfg.RCVBuf,
		SNDBuf:     s.cfg.SNDBuf,
		FaultDieAt: s.cfg.FaultDieAt,
		// The acceptor created when this process commits the transferred
		// listener must become the server's acceptor, otherwise its next
		// upgrade has nothing to detach.
		OnListener: func(acc *reactor.Acceptor) { s.acceptor = acc },
	})
	if err := agent.Serve(ctrl); err != nil {
		ctrl.Close()
		if !agent.HasCommit() {
			s.stopReactors()
			return fmt.Errorf("successor: %w",err)
		}
		// A failed control exchange is not authorization to destroy sockets
		// already committed to this process. Keep serving them, but never
		// initiate a new upgrade from this degraded owner.
		s.degraded.Store(true)
		fmt.Fprintf(os.Stderr,"continuum: preserving committed sessions after control failure: %v\n",err)
		ticker:=time.NewTicker(time.Second)
		defer ticker.Stop()
		for {
			select{
			case <-ctx.Done():s.shutdown();return nil
			case <-ticker.C:
				if s.acceptor==nil && s.totalActive()==0{s.shutdown();return nil}
			}
		}
	}
	ctrl.Close()
	s.stats.Owner.Role = "owner"
	s.stats.SetMigration(telemetry.MigrationView{InProgress: false, Phase: "promoted"})
	fmt.Fprintf(os.Stderr, "continuum: promoted pid=%d build=%s incarnation=%d active=%d\n",
		os.Getpid(), s.cfg.Build, s.incarnation, s.totalActive())
	if err := s.startAdmin(true); err != nil {
		s.stopReactors()
		return err
	}
	select {
	case <-ctx.Done():
		s.shutdown()
		return nil
	case <-s.done:
		s.admin.close()
		s.stopReactors()
		return nil
	}
}

func (s *Server) totalActive() int64 {
	var n int64
	for _, r := range s.reactors {
		n += r.Active()
	}
	return n
}

func controlPath() string {
	return filepath.Join(os.TempDir(), fmt.Sprintf("continuum-%d", os.Getpid()), "control.sock")
}

func (s *Server) requestUpgrade() (bool, error) {
	if !s.trafficArmed.Load() { return false, errors.New("traffic not armed") }
	if s.degraded.Load() {
		return false, errors.New("process is in a degraded post-failure state")
	}
	if s.draining.Load() {
		return false, errors.New("process is draining")
	}
	if !s.upgradeMu.TryLock() {
		return false, errors.New("upgrade already in progress")
	}
	s.upgradeActive.Store(true)
	go func() {
		defer s.upgradeMu.Unlock()
		defer s.upgradeActive.Store(false)
		if err := s.upgrade(); err != nil {
			fmt.Fprintf(os.Stderr, "continuum: upgrade failed: %v\n", err)
			s.lastErr.Store(err.Error())
			s.stats.SetMigration(telemetry.MigrationView{
				InProgress: false,
				Phase:      "failed",
				LastError:  err.Error(),
			})
		}
	}()
	return true, nil
}

func (s *Server) upgrade() error {
	if s.controlLn == nil {
		return errors.New("no control listener")
	}
	// Retain the legacy 64-FD default for mixed-version upgrades.
	// Larger batches are explicitly opt-in for compatible successor binaries.
	workers:=1
	if value:=os.Getenv("CONTINUUM_MIGRATION_WORKERS");value!=""{
		n,err:=strconv.Atoi(value)
		if err!=nil || n<1 || n>8{return fmt.Errorf("invalid CONTINUUM_MIGRATION_WORKERS %q",value)}
		workers=n
	}
	batch := 64
	if value := os.Getenv("CONTINUUM_MIGRATION_BATCH"); value != "" {
		n, err := strconv.Atoi(value)
		if err != nil || n < 1 || n > migration.MaxFDsPerMsg {
			return fmt.Errorf("invalid CONTINUUM_MIGRATION_BATCH %q", value)
		}
		batch = n
	}
	token := make([]byte, 32)
	if _, err := rand.Read(token); err != nil {
		return err
	}
	exe := s.cfg.NextBinary
	if exe == "" {
		exe = "/proc/self/exe"
	}
	args := []string{"--role=join", "--join=" + s.controlPath}
	if s.cfg.NextBinary != "" {
		args = append(args, "--next-binary="+s.cfg.NextBinary)
	}
	if s.cfg.ChildFaultDieAt != "" {
		args = append(args, "--fault-die-at="+s.cfg.ChildFaultDieAt)
	}
	cmd := exec.Command(exe, args...)
	cmd.Env = append(os.Environ(), "CONTINUUM_UPGRADE_TOKEN="+hex.EncodeToString(token))
	cmd.Stdout = os.Stdout
	cmd.Stderr = os.Stderr
	if err := cmd.Start(); err != nil {
		return fmt.Errorf("spawn successor %s: %w", exe, err)
	}
	fmt.Fprintf(os.Stderr, "continuum: spawned successor pid=%d binary=%s\n", cmd.Process.Pid, exe)

	ctrl, ji, err := migration.AcceptControl(s.controlLn, cmd.Process.Pid, token)
	if err != nil {
		s.killChild(cmd)
		return fmt.Errorf("successor join: %w", err)
	}
	accept := migration.JoinAccept{
		ProtocolVersion: protocol.Version,
		SnapshotVersion: session.SnapshotVersion,
		Incarnation:     s.incarnation + 1,
		Reactors:        uint32(s.cfg.Reactors),
		IntervalNanos:   uint64(s.cfg.Interval.Nanoseconds()),
		PayloadBytes:    uint32(s.cfg.PayloadBytes),
		MaxOut:          uint32(s.cfg.MaxOut),
		OutHigh:         uint32(s.cfg.OutHigh),
		Backlog:         uint32(s.cfg.Backlog),
		RCVBuf:          int32(s.cfg.RCVBuf),
		SNDBuf:          int32(s.cfg.SNDBuf),
		AdminAddr:       s.cfg.AdminAddr,
		OwnerBuild:      s.cfg.Build,
		OwnerPID:        uint32(os.Getpid()),
	}
	if err := ctrl.Send(migration.MsgJoinAccept, 0, accept.Encode(), nil); err != nil {
		s.killChild(cmd)
		return fmt.Errorf("send join accept: %w", err)
	}

	co := migration.NewCoordinator(migration.Options{
		Reactors:        s.reactors,
		Stats:           s.stats,
		BatchConns:      batch,
		Workers: workers,
		BatchBytes:      256 << 10,
		MaxOut:          s.cfg.MaxOut,
		SnapshotVersion: session.SnapshotVersion,
	})
	s.coordinator = co
	detach := func() (int, error) {
		if s.acceptor == nil {
			return -1, errors.New("acceptor missing")
		}
		fd, err := s.acceptor.Detach()
		s.acceptor = nil
		return fd, err
	}
	err = co.Run(ctrl, cmd.Process.Pid, ji.Build, detach)
	if err != nil {
		ctrl.Close()
		s.handleUpgradeFailure(cmd, co)
		return err
	}
	fmt.Fprintf(os.Stderr, "continuum: upgrade complete pid=%d successor=%d handoff_count=%d\n",
		os.Getpid(), cmd.Process.Pid, s.stats.Handoff.Snapshot().Count)
	ctrl.Close()
	// Success: the child owns every connection and the listener. Do not wait
	// for it; it outlives us. Signal the run loop to exit after cleanup.
	select {
	case s.done <- struct{}{}:
	default:
	}
	return nil
}

func (s *Server) handleUpgradeFailure(cmd *exec.Cmd, co *migration.Coordinator) {
	if co.CommittedBatches()>0 || co.SentCommit() || co.Ambiguous() || co.ListenerCommitAttempted(){
		// Never kill a successor that might own live sockets.
		co.ClosePending()
		if fd:=co.TakeListener();fd>=0{
			acc,err:=reactor.NewAcceptor(fd,s.reactors,s.stats,s.cfg.Backlog,s.cfg.RCVBuf,s.cfg.SNDBuf)
			if err!=nil{_ = closeFD(fd)}else{s.acceptor=acc;acc.Start()}
		}
		s.degraded.Store(true)
		if cmd!=nil && cmd.Process!=nil{go func(){_ = cmd.Wait()}()}
		return
	}
	// Kill and reap the successor so the kernel releases every prepared fd.
	// Only after an observed process exit can a pre-commit snapshot be safely
	// restored. A commit that may have been received is never rolled back.
	killed := true
	if cmd != nil && cmd.Process != nil {
		_ = cmd.Process.Kill()
		waitCh := make(chan struct{}, 1)
		go func() { _ = cmd.Wait(); waitCh <- struct{}{} }()
		select {
		case <-waitCh:
		case <-time.After(5 * time.Second):
			killed = false
		}
	}
	if !killed {
		co.ClosePending()
	} else {
		if err := co.RestorePending(); err != nil {
			fmt.Fprintf(os.Stderr, "continuum: restore pending sessions: %v\n", err)
		}
	}
	if fd := co.TakeListener(); fd >= 0 {
		acc, err := reactor.NewAcceptor(fd, s.reactors, s.stats, s.cfg.Backlog, s.cfg.RCVBuf, s.cfg.SNDBuf)
		if err != nil {
			fmt.Fprintf(os.Stderr, "continuum: restart acceptor: %v\n", err)
			_ = closeFD(fd)
			s.degraded.Store(true)
			return
		}
		s.acceptor = acc
		acc.Start()
	}
	if co.CommittedBatches() > 0 {
		// The successor owned some sessions when it died/was killed; those
		// clients observed resets. The old process keeps serving everything
		// it still owns, but this upgrade did not preserve continuity.
		s.degraded.Store(true)
	}
}

func (s *Server) killChild(cmd *exec.Cmd) {
	if cmd == nil || cmd.Process == nil {
		return
	}
	_ = cmd.Process.Kill()
	_ = cmd.Wait()
}

func (s *Server) Drain() (int, error) {
	if s.upgradeActive.Load() {
		return 0, errors.New("cannot drain during an upgrade")
	}
	if !s.draining.CompareAndSwap(false, true) {
		return 0, errors.New("already draining")
	}
	if s.acceptor != nil {
		s.acceptor.Stop()
		s.acceptor = nil
	}
	n := 0
	for _, r := range s.reactors {
		n += r.Drain()
	}
	return n, nil
}

func (s *Server) shutdown() {
	if s.acceptor != nil {
		s.acceptor.Stop()
		s.acceptor = nil
	}
	if s.admin != nil {
		s.admin.close()
	}
	if s.controlLn != nil {
		s.controlLn.Close()
	}
	s.stopReactors()
}

func (s *Server) stopReactors() {
	for _, r := range s.reactors {
		_ = r.Stop()
	}
	s.reactors = nil
}

func closeFD(fd int) error {
	if fd < 0 {
		return nil
	}
	return unix.Close(fd)
}

func (s *Server) armTraffic() error {
	s.upgradeMu.Lock()
	defer s.upgradeMu.Unlock()
	if s.trafficArmed.Load() { return nil }
	if s.draining.Load() || s.degraded.Load() { return errors.New("cannot arm drained or degraded owner") }
	for _, r := range s.reactors {
		if err := r.ArmTraffic(); err != nil { return err }
	}
	s.trafficArmed.Store(true)
	return nil
}
