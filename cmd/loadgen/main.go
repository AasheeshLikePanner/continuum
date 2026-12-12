package main

import (
	"flag"
	"fmt"
	"os"
	"time"

	"github.com/aasheesh/continuum/internal/loadgen"
)

func main() {
	cfg := loadgen.Config{}
	var stopAfter time.Duration
	var sourceIPs string
	flag.StringVar(&cfg.Addr, "addr", "127.0.0.1:9000", "server data address")
	flag.StringVar(&cfg.AdminAddr, "admin", "127.0.0.1:9101", "loadgen admin listen address")
	flag.StringVar(&cfg.ServerAdmin, "server-admin", "http://127.0.0.1:9001", "server admin base URL for drain")
	flag.IntVar(&cfg.Conns, "conns", 1, "number of connections")
	flag.Float64Var(&cfg.Rate, "rate", 1, "client DATA messages per second per connection")
	flag.IntVar(&cfg.Payload, "payload", 128, "payload bytes")
	flag.StringVar(&sourceIPs, "source-ips", "", "comma-separated local source IPs")
	flag.IntVar(&cfg.ConnectRate, "connect-rate", 5000, "connections per second during establishment")
	flag.DurationVar(&stopAfter, "stop-after", 0, "stop sending after this duration (0 = wait for admin stop)")
	flag.StringVar(&cfg.JSONPath, "json", "", "write result JSON here")
	flag.StringVar(&cfg.CSVPath, "csv", "", "write per-connection CSV here")
	flag.StringVar(&cfg.Build, "build", "loadgen", "client build label")
	flag.Parse()
	cfg.StopAfter = stopAfter
	cfg.SourceIPs = loadgen.ParseIPList(sourceIPs)

	if err := loadgen.Run(cfg); err != nil {
		fmt.Fprintf(os.Stderr, "loadgen: %v\n", err)
		os.Exit(1)
	}
}
