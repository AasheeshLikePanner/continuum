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
	snap := s.stats.Snapshot()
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
