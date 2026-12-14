package reactor

import (
	"errors"
	"testing"

	"github.com/aasheesh/continuum/internal/protocol"
	"github.com/aasheesh/continuum/internal/session"
	"github.com/aasheesh/continuum/internal/telemetry"
)

func TestConsumeSnapshotAtEverySplit(t *testing.T) {
	const id = 123
	const n = 128
	var stream []byte
	want := protocol.InitialDigest()
	for seq := uint64(0); seq < 3; seq++ {
		p := make([]byte, n)
		protocol.FillPayload(p, id, protocol.DirClientToServer, seq)
		stream = protocol.AppendFrame(stream, protocol.TypeData, 0, id, seq, p)
		want = protocol.DigestStep(want, seq, p)
	}
	for split := 0; split <= len(stream); split++ {
		r := &Reactor{cfg: Config{PayloadBytes: n}, stats: &telemetry.Server{}}
		s := &Session{State: session.New(id, 1000000000, n)}
		s.State.SetFlag(session.FlagWelcomed, true)
		if err := r.consume(s, stream[:split]); err != nil {
			t.Fatalf("split %d: before snapshot: %v", split, err)
		}
		raw, err := s.State.Encode(protocol.MaxFrame, 65536)
		if err != nil {
			t.Fatal(err)
		}
		state, err := session.Decode(raw, protocol.MaxFrame, 65536, protocol.Version)
		if err != nil {
			t.Fatal(err)
		}
		next := &Session{State: state}
		r2 := &Reactor{cfg: Config{PayloadBytes: n}, stats: &telemetry.Server{}}
		if err := r2.consume(next, stream[split:]); err != nil {
			t.Fatalf("split %d: after snapshot: %v", split, err)
		}
		if next.State.ExpectedIn != 3 || next.State.AckDigest != want || len(next.State.Partial) != 0 || !next.State.PendingAck() {
			t.Fatalf("split %d: corrupted receive state", split)
		}
	}
}

func TestConsumeRejectsPatternWithoutAdvancingState(t *testing.T) {
	r := &Reactor{cfg: Config{PayloadBytes: 128}, stats: &telemetry.Server{}}
	s := &Session{State: session.New(123, 1000000000, 128)}
	s.State.SetFlag(session.FlagWelcomed, true)
	p := make([]byte, 128)
	protocol.FillPayload(p, 123, protocol.DirClientToServer, 0)
	p[127] ^= 1
	// Recompute CRC so deterministic pattern validation must reject this.
	frame := protocol.AppendFrame(nil, protocol.TypeData, 0, 123, 0, p)
	if err := r.consume(s, frame); !errors.Is(err, protocolErrDigest) {
		t.Fatalf("got %v", err)
	}
	if s.State.ExpectedIn != 0 || s.State.AckDigest != protocol.InitialDigest() || s.State.PendingAck() {
		t.Fatal("corrupt data advanced receive state")
	}
}
