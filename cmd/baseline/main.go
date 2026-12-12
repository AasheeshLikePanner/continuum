// Command baseline is the comparison server for Continuum benchmarks.
//
// It speaks the same wire protocol as the continuum owner but deliberately uses
// the conventional Go architecture: one goroutine per connection direction,
// time.Timer per connection, and no epoll reactor, session snapshot, or
// migration support. It exists to measure what the migration machinery costs
// and what a straightforward server achieves under the identical load
// generator. It is not a second implementation of Continuum.
package main

import (
	"context"
	"crypto/rand"
	"encoding/binary"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"hash/crc32"
	"io"
	"net"
	"net/http"
	"os"
	"os/signal"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"golang.org/x/sys/unix"

	"github.com/aasheesh/continuum/internal/protocol"
)

var crcTable = crc32.MakeTable(crc32.Castagnoli)

type server struct {
	listen   string
	admin    string
	interval time.Duration
	payload  int
	build    string

	ln       net.Listener
	session  atomic.Uint64
	cookie   uint64
	stopping atomic.Bool

	accepted atomic.Int64
	active   atomic.Int64
	framesOut atomic.Int64
	framesIn  atomic.Int64
	acksSent  atomic.Int64

	mu    sync.Mutex
	conns map[*conn]struct{}
	wg    sync.WaitGroup
}

type conn struct {
	srv     *server
	nc      net.Conn
	session uint64
	cookie  uint64

	readBuf    []byte
	payloadBuf []byte
	frameBuf   []byte
	writeMu    sync.Mutex
	ended      bool
	done       chan struct{}
	closeOnce  sync.Once

	nextOut    uint64
	outDigest  uint64
	expectedIn uint64
	ackDigest  uint64
}

func main() {
	var cfg server
	flag.StringVar(&cfg.listen, "listen", "127.0.0.1:9000", "TCP listen address")
	flag.StringVar(&cfg.admin, "admin", "127.0.0.1:9011", "stats HTTP address")
	flag.DurationVar(&cfg.interval, "interval", time.Second, "server DATA interval per connection")
	flag.IntVar(&cfg.payload, "payload", 128, "DATA payload bytes")
	flag.StringVar(&cfg.build, "build", "baseline", "build label returned in WELCOME")
	flag.Parse()
	if cfg.payload <= 0 || cfg.payload > protocol.MaxPayload {
		fmt.Fprintln(os.Stderr, "baseline: payload out of range")
		os.Exit(2)
	}
	if cfg.interval <= 0 {
		fmt.Fprintln(os.Stderr, "baseline: interval must be positive")
		os.Exit(2)
	}
	cfg.conns = make(map[*conn]struct{})
	var seed [8]byte
	if _, err := rand.Read(seed[:]); err != nil {
		panic(err)
	}
	cfg.cookie = binary.LittleEndian.Uint64(seed[:])

	ln, err := net.Listen("tcp", cfg.listen)
	if err != nil {
		fmt.Fprintf(os.Stderr, "baseline: listen: %v\n", err)
		os.Exit(1)
	}
	cfg.ln = ln
	if cfg.admin != "" {
		go cfg.serveAdmin()
	}
	fmt.Fprintf(os.Stderr, "baseline: pid=%d listen=%s admin=%s interval=%s payload=%d conns=goroutine-per-connection\n",
		os.Getpid(), cfg.listen, cfg.admin, cfg.interval, cfg.payload)

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	go func() {
		<-ctx.Done()
		cfg.drain()
	}()

	for {
		nc, err := ln.Accept()
		if err != nil {
			if cfg.stopping.Load() {
				break
			}
			if ne, ok := err.(net.Error); ok && ne.Timeout() {
				continue
			}
			fmt.Fprintf(os.Stderr, "baseline: accept: %v\n", err)
			break
		}
		cfg.wg.Add(1)
		go cfg.handle(nc)
	}
	cfg.drain()
	done := make(chan struct{})
	go func() { cfg.wg.Wait(); close(done) }()
	select {
	case <-done:
	case <-time.After(10 * time.Second):
	}
}

func (s *server) handle(nc net.Conn) {
	defer s.wg.Done()
	s.accepted.Add(1)
	readBufSize := s.payload
	if readBufSize < 256 {
		readBufSize = 256
	}
	c := &conn{
		srv: s, nc: nc,
		session: s.session.Add(1) ^ uint64(time.Now().UnixNano()),
		cookie:  s.cookie,
		readBuf:   make([]byte, readBufSize),
		ackDigest: protocol.InitialDigest(),
		outDigest: protocol.InitialDigest(),
		done:      make(chan struct{}),
	}
	_ = nc.SetDeadline(time.Now().Add(15 * time.Second))
	h, payload, err := c.readFrame()
	if err != nil || h.Type != protocol.TypeHello {
		s.closeConn(c)
		return
	}
	hello, err := protocol.DecodeHello(payload)
	if err != nil {
		_, _ = nc.Write(protocol.AppendFrame(nil, protocol.TypeError, 0, c.session, 0, []byte("bad hello")))
		s.closeConn(c)
		return
	}
	_ = hello
	w := protocol.Welcome{
		ProtocolVersion: protocol.Version,
		SnapshotVersion: 1,
		SessionID:       c.session,
		ServerCookie:    c.cookie,
		IntervalNanos:   uint64(s.interval),
		PayloadBytes:    uint32(s.payload),
		PID:             uint32(os.Getpid()),
		Incarnation:     1,
		Build:           s.build,
	}
	c.payloadBuf = make([]byte, s.payload)
	c.frameBuf = make([]byte, 0, protocol.HeaderSize+s.payload)
	if _, err := c.write(protocol.AppendFrame(nil, protocol.TypeWelcome, 0, c.session, 0, w.Encode())); err != nil {
		s.closeConn(c)
		return
	}
	_ = nc.SetDeadline(time.Time{})
	s.mu.Lock()
	s.conns[c] = struct{}{}
	s.mu.Unlock()
	s.active.Add(1)

	go c.writeLoop()
	c.readLoop()

	s.mu.Lock()
	delete(s.conns, c)
	s.mu.Unlock()
	s.active.Add(-1)
	s.closeConn(c)
}

func (c *conn) readFrame() (protocol.Header, []byte, error) {
	var hb [protocol.HeaderSize]byte
	if _, err := io.ReadFull(c.nc, hb[:]); err != nil {
		return protocol.Header{}, nil, err
	}
	h, err := protocol.DecodeHeader(hb[:])
	if err != nil {
		return h, nil, err
	}
	if int(h.Length) > len(c.readBuf) {
		return h, nil, protocol.ErrPayloadTooBig
	}
	payload := c.readBuf[:h.Length]
	if _, err := io.ReadFull(c.nc, payload); err != nil {
		return h, nil, err
	}
	if crc32.Checksum(payload, crcTable) != h.Checksum {
		return h, nil, protocol.ErrChecksum
	}
	return h, payload, nil
}

func (c *conn) readLoop() {
	for {
		h, payload, err := c.readFrame()
		if err != nil {
			return
		}
		if h.SessionID != c.session {
			return
		}
		switch h.Type {
		case protocol.TypeData:
			if h.Sequence != c.expectedIn {
				return
			}
			if !protocol.CheckPayload(payload, c.session, protocol.DirClientToServer, h.Sequence) {
				return
			}
			c.expectedIn++
			c.ackDigest = protocol.DigestStep(c.ackDigest, h.Sequence, payload)
			c.srv.framesIn.Add(1)
			recv := monoNow()
			ack := protocol.AckPayload{
				Sequence:   h.Sequence,
				Digest:     c.ackDigest,
				RecvMonoNs: recv,
				AckMonoNs:  monoNow(),
			}
			if _, err := c.write(protocol.AppendFrame(nil, protocol.TypeAck, 0, c.session, 0, ack.Encode())); err != nil {
				return
			}
			c.srv.acksSent.Add(1)
		case protocol.TypeAck:
			// The load generator acknowledges each server frame. Accounting for
			// that frame races with this reader by design: the client can ACK a
			// byte that is already on the wire before the writer goroutine has
			// incremented nextOut. Only decode; the load generator is the
			// verifier, and this reference server has no snapshot history to
			// check a cumulative digest against.
			if _, err := protocol.DecodeAck(payload); err != nil {
				return
			}
		default:
			return
		}
	}
}

func (c *conn) writeLoop() {
	timer := time.NewTimer(c.srv.interval)
	defer timer.Stop()
	for {
		select {
		case <-c.done:
			return
		case <-timer.C:
		}
		seq := c.nextOut
		protocol.FillPayload(c.payloadBuf, c.session, protocol.DirServerToClient, seq)
		frame := protocol.AppendFrame(c.frameBuf[:0], protocol.TypeData, 0, c.session, seq, c.payloadBuf)
		if err := c.writeData(seq, frame); err != nil {
			return
		}
		timer.Reset(c.srv.interval)
	}
}

// writeData makes the stream counters part of the write critical section so
// END can never report fewer frames than have actually reached the socket.
func (c *conn) writeData(seq uint64, frame []byte) error {
	c.writeMu.Lock()
	defer c.writeMu.Unlock()
	if c.ended {
		return net.ErrClosed
	}
	if _, err := c.nc.Write(frame); err != nil {
		return err
	}
	c.outDigest = protocol.DigestStep(c.outDigest, seq, c.payloadBuf)
	c.nextOut = seq + 1
	c.srv.framesOut.Add(1)
	return nil
}

func (c *conn) write(frame []byte) (int, error) {
	c.writeMu.Lock()
	defer c.writeMu.Unlock()
	if c.ended {
		return 0, net.ErrClosed
	}
	return c.nc.Write(frame)
}

func (c *conn) end() {
	c.writeMu.Lock()
	if c.ended {
		c.writeMu.Unlock()
		return
	}
	c.ended = true
	end := protocol.EndPayload{
		NextSequence: c.nextOut,
		Digest:       c.outDigest,
		Frames:       c.nextOut,
		Bytes:        c.nextOut * uint64(c.srv.payload),
	}
	_, _ = c.nc.Write(protocol.AppendFrame(nil, protocol.TypeEnd, 0, c.session, 0, end.Encode()))
	c.writeMu.Unlock()
	c.closeOnce.Do(func() { close(c.done) })
	_ = c.nc.Close()
}

func (s *server) closeConn(c *conn) {
	c.end()
}

func (s *server) drain() {
	if !s.stopping.CompareAndSwap(false, true) {
		return
	}
	_ = s.ln.Close()
	s.mu.Lock()
	conns := make([]*conn, 0, len(s.conns))
	for c := range s.conns {
		conns = append(conns, c)
	}
	s.mu.Unlock()
	for _, c := range conns {
		c.end()
	}
}

func (s *server) serveAdmin() {
	mux := http.NewServeMux()
	mux.HandleFunc("/stats", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"pid": os.Getpid(), "active": s.active.Load(),
			"accepted": s.accepted.Load(), "server_frames": s.framesOut.Load(),
			"client_frames": s.framesIn.Load(), "acks_sent": s.acksSent.Load(),
		})
	})
	mux.HandleFunc("/health", func(w http.ResponseWriter, r *http.Request) {
		_, _ = w.Write([]byte(`{"ok":true}`))
	})
	mux.HandleFunc("/drain", func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			http.Error(w, "POST required", http.StatusMethodNotAllowed)
			return
		}
		s.drain()
		_, _ = w.Write([]byte(`{"draining":true}`))
	})
	srv := &http.Server{Addr: s.admin, Handler: mux, ReadHeaderTimeout: 3 * time.Second}
	if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
		fmt.Fprintf(os.Stderr, "baseline: admin: %v\n", err)
	}
}

func monoNow() int64 {
	var ts unix.Timespec
	if err := unix.ClockGettime(unix.CLOCK_MONOTONIC, &ts); err != nil {
		return time.Now().UnixNano()
	}
	return ts.Nano()
}
