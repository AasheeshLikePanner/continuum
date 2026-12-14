package server

import (
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/http/pprof"
	"os"
	"time"

	"github.com/aasheesh/continuum/internal/telemetry"
	"github.com/aasheesh/continuum/internal/reactor"
)

type adminServer struct {
	srv *http.Server
	ln  net.Listener
}

type adminStats struct {
	telemetry.Snapshot
	UpgradeActive bool   `json:"upgrade_active"`
	Degraded      bool   `json:"degraded"`
	Draining      bool   `json:"draining"`
	UpgradeError  string `json:"upgrade_error,omitempty"`
}

func (s *Server) startAdmin(retry bool) error {
	deadline := time.Now().Add(120 * time.Second)
	for {
		ln, err := net.Listen("tcp", s.cfg.AdminAddr)
		if err == nil {
			mux := http.NewServeMux()
			mux.HandleFunc("/stats", s.handleStats)
			mux.HandleFunc("/owner",s.handleOwner)
			mux.HandleFunc("/debug/socket-memory",s.handleSocketMemory)
			mux.HandleFunc("/debug/reactor-scheduling",s.handleReactorScheduling)
			mux.HandleFunc("/upgrade", s.handleUpgrade)
			mux.HandleFunc("/drain", s.handleDrain)
			mux.HandleFunc("/arm-traffic", func(w http.ResponseWriter, r *http.Request) {
				if r.Method != http.MethodPost { http.Error(w,"POST required",http.StatusMethodNotAllowed); return }
				if err := s.armTraffic(); err != nil { http.Error(w,err.Error(),http.StatusConflict); return }
				w.WriteHeader(http.StatusOK)
			})
			mux.HandleFunc("/health", func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Content-Type", "application/json")
				_, _ = w.Write([]byte(`{"ok":true}`))
			})
			// Profiling lives on the admin listener, never on the data path.
			mux.HandleFunc("/debug/pprof/", pprof.Index)
			mux.HandleFunc("/debug/pprof/cmdline", pprof.Cmdline)
			mux.HandleFunc("/debug/pprof/profile", pprof.Profile)
			mux.HandleFunc("/debug/pprof/symbol", pprof.Symbol)
			mux.HandleFunc("/debug/pprof/trace", pprof.Trace)
			srv := &http.Server{
				Handler:           mux,
				ReadHeaderTimeout: 3 * time.Second,
				IdleTimeout:       30 * time.Second,
			}
			s.admin = &adminServer{srv: srv, ln: ln}
			go func() {
				if err := srv.Serve(ln); err != nil && !errors.Is(err, http.ErrServerClosed) {
					fmt.Fprintf(os.Stderr, "continuum: admin server: %v\n", err)
				}
			}()
			return nil
		}
		if !retry {
			return fmt.Errorf("admin listen %s: %w", s.cfg.AdminAddr, err)
		}
		if time.Now().After(deadline) {
			return fmt.Errorf("admin listen %s: %w", s.cfg.AdminAddr, err)
		}
		time.Sleep(100 * time.Millisecond)
	}
}

func (a *adminServer) close() {
	if a == nil {
		return
	}
	_ = a.srv.Close()
}

func (s *Server) handleStats(w http.ResponseWriter, r *http.Request) {
	var snap telemetry.Snapshot
	if r.URL.Query().Get("detail")=="0"{snap=s.stats.FastSnapshot()}else{snap=s.stats.Snapshot()}
	errStr, _ := s.lastErr.Load().(string)
	out := adminStats{
		Snapshot:      snap,
		UpgradeActive: s.upgradeActive.Load(),
		Degraded:      s.degraded.Load(),
		Draining:      s.draining.Load(),
		UpgradeError:  errStr,
	}
	w.Header().Set("Content-Type", "application/json")
	enc := json.NewEncoder(w)
	_ = enc.Encode(out)
}

func (s *Server) handleUpgrade(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "POST required", http.StatusMethodNotAllowed)
		return
	}
	ok, err := s.requestUpgrade()
	w.Header().Set("Content-Type", "application/json")
	if !ok {
		w.WriteHeader(http.StatusConflict)
		_ = json.NewEncoder(w).Encode(map[string]any{"accepted": false, "error": err.Error()})
		return
	}
	w.WriteHeader(http.StatusAccepted)
	_ = json.NewEncoder(w).Encode(map[string]any{"accepted": true})
}

func (s *Server) handleDrain(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		http.Error(w, "POST required", http.StatusMethodNotAllowed)
		return
	}
	n, err := s.Drain()
	w.Header().Set("Content-Type", "application/json")
	if err != nil {
		w.WriteHeader(http.StatusConflict)
		_ = json.NewEncoder(w).Encode(map[string]any{"draining": false, "error": err.Error()})
		return
	}
	_ = json.NewEncoder(w).Encode(map[string]any{"draining": true, "sessions": n})
}

// Diagnostics are explicit, bounded and not part of the regular stats path.
// A timeout cannot stop network I/O or fabricate an empty successful sample.
func(s *Server)handleSocketMemory(w http.ResponseWriter,req *http.Request){
	if req.Method!=http.MethodGet{http.Error(w,"GET required",http.StatusMethodNotAllowed);return}
	type result struct{Sample reactor.SocketMemorySample;Err error}
	ch:=make(chan result,len(s.reactors))
	for _,r:=range s.reactors{go func(r *reactor.Reactor){v,err:=r.SampleSocketMemory(req.Context(),64);ch<-result{v,err}}(r)}
	samples:=make([]reactor.SocketMemorySample,0,len(s.reactors))
	for range s.reactors{
		select{
		case <-req.Context().Done():return
		case x:=<-ch:
			if x.Err!=nil{http.Error(w,x.Err.Error(),http.StatusServiceUnavailable);return}
			samples=append(samples,x.Sample)
		}
	}
	w.Header().Set("Content-Type","application/json")
	_ = json.NewEncoder(w).Encode(samples)
}

// Migration polling requires only ownership, state, and measured handoff
// latency; it must not enumerate descriptors or stop data reactors.
func(s *Server)handleOwner(w http.ResponseWriter,r *http.Request){
	errStr,_:=s.lastErr.Load().(string)
	out:=struct{
		Owner telemetry.Owner `json:"owner"`
		Handoff telemetry.HistogramView `json:"handoff"`
		UpgradeActive bool `json:"upgrade_active"`
		Degraded bool `json:"degraded"`
		UpgradeError string `json:"upgrade_error,omitempty"`
	}{s.stats.Owner,s.stats.Handoff.Snapshot(),s.upgradeActive.Load(),s.degraded.Load(),errStr}
	w.Header().Set("Content-Type","application/json")
	_ = json.NewEncoder(w).Encode(out)
}

func(s *Server)handleReactorScheduling(w http.ResponseWriter,req *http.Request){
 if req.Method!=http.MethodGet{http.Error(w,"GET required",http.StatusMethodNotAllowed);return}
 out:=make([]reactor.ThreadScheduling,0,len(s.reactors))
 for _,r:=range s.reactors{out=append(out,r.ThreadScheduling())}
 w.Header().Set("Content-Type","application/json")
 _=json.NewEncoder(w).Encode(out)
}
