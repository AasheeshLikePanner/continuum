package main

import (
	"context"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"runtime"
	"syscall"
	"time"

	"github.com/aasheesh/continuum/internal/server"
)

// buildID is set with -ldflags "-X main.buildID=..." so two independently
// built processes are distinguishable to clients.
var buildID = "dev"

func main() {
	cfg := server.Config{}
	var interval time.Duration
	flag.StringVar(&cfg.ListenAddr, "listen", "127.0.0.1:9000", "TCP listen address")
	flag.StringVar(&cfg.AdminAddr, "admin", "127.0.0.1:9001", "admin HTTP listen address")
	flag.IntVar(&cfg.Reactors, "reactors", 4, "number of epoll reactors")
	flag.DurationVar(&interval, "interval", time.Second, "server DATA interval per connection")
	flag.IntVar(&cfg.PayloadBytes, "payload", 128, "DATA payload bytes")
	flag.IntVar(&cfg.MaxOut, "max-out", 64<<10, "maximum pending output per connection")
	flag.IntVar(&cfg.OutHigh, "out-high", 48<<10, "output high watermark")
	flag.Int64Var(&cfg.GlobalQueued, "global-queued", 256<<20, "global pending output budget")
	flag.IntVar(&cfg.Backlog, "backlog", 65535, "listen backlog")
	flag.IntVar(&cfg.RCVBuf, "rcvbuf", 0, "accepted socket SO_RCVBUF (0 = kernel default)")
	flag.IntVar(&cfg.SNDBuf, "sndbuf", 0, "accepted socket SO_SNDBUF (0 = kernel default)")
	flag.StringVar(&cfg.NextBinary, "next-binary", "", "binary to launch for the next upgrade")
	flag.StringVar(&cfg.Role, "role", "owner", "owner or join")
	flag.StringVar(&cfg.JoinPath, "join", "", "parent control socket path (join mode)")
	flag.StringVar(&cfg.FaultDieAt, "fault-die-at", "", "test-only: die at prepare-received|prepared|commit-received|active")
	flag.StringVar(&cfg.ChildFaultDieAt, "child-fault-die-at", "", "test-only: pass a fault to the spawned successor")
	flag.Parse()
	cfg.Interval = interval
	cfg.Build = buildID

	fmt.Fprintf(os.Stderr, "continuum: build=%s pid=%d go=%s gomaxprocs=%d role=%s\n",
		buildID, os.Getpid(), runtime.Version(), runtime.GOMAXPROCS(0), cfg.Role)

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := server.Run(ctx, cfg); err != nil {
		fmt.Fprintf(os.Stderr, "continuum: fatal: %v\n", err)
		os.Exit(1)
	}
}
