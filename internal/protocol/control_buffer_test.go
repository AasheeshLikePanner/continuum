package protocol

import (
	"bytes"
	"testing"
)

func BenchmarkControlFrame(b *testing.B) {
	ack := AckPayload{Sequence: 7, Digest: 10, RecvMonoNs: 9, AckMonoNs: 11}
	mig := Migrated{ServerCookie: 12, PID: 7, Incarnation: 2, Build: "same-process"}
	welcome := Welcome{ProtocolVersion: 1, SnapshotVersion: 1, SessionID: 77, ServerCookie: 12, IntervalNanos: 1e9, PayloadBytes: 128, PID: 7, Incarnation: 1, Build: "same-process"}
	end := EndPayload{NextSequence: 8, Digest: 10, Frames: 8, Bytes: 1024}
	for _, tc := range []struct {
		name   string
		typ    uint8
		encode func([]byte) []byte
	}{{"ACK", TypeAck, ack.AppendTo}, {"MIGRATED", TypeMigrated, mig.AppendTo}, {"WELCOME", TypeWelcome, welcome.AppendTo}, {"END", TypeEnd, end.AppendTo}} {
		b.Run(tc.name, func(b *testing.B) {
			frame := make([]byte, 0, 350)
			var scratch [42 + 256]byte
			b.ReportAllocs()
			for b.Loop() {
				frame = AppendFrame(frame[:0], tc.typ, 0, 77, 7, tc.encode(scratch[:0]))
				if bytes.Equal(frame, nil) {
					b.Fatal("empty frame")
				}
			}
		})
	}
}

// Reuse a dirty buffer and preserve bytes preceding the payload, including
// maximum-length build names. Independent wire decoders run in loadgen tests.
func TestControlPayloadAppend(t *testing.T) {
	type appender interface {
		Encode() []byte
		AppendTo([]byte) []byte
	}
	name := string(bytes.Repeat([]byte("x"), 256))
	prefix := []byte("prefix")
	for _, p := range []appender{
		Welcome{ProtocolVersion: 1, SnapshotVersion: 2, SessionID: 9, ServerCookie: 12, IntervalNanos: 1e9, PayloadBytes: 128, PID: 44, Incarnation: 2, Build: name},
		Migrated{ServerCookie: 12, PID: 7, Incarnation: 2, Build: name},
		AckPayload{Sequence: 1, Digest: 0xffffffff, RecvMonoNs: 1, AckMonoNs: 2},
		EndPayload{NextSequence: 9, Digest: 10, Frames: 9, Bytes: 1152},
	} {
		want := append([]byte("prefix"), p.Encode()...)
		scratch := bytes.Repeat([]byte{0xe3}, len(prefix)+42+256)
		copy(scratch, prefix)
		if got := p.AppendTo(scratch[:len(prefix)]); !bytes.Equal(got, want) || &got[0] != &scratch[0] {
			t.Fatalf("%T: failed in-place encoding", p)
		}
		if got := p.AppendTo(prefix[:len(prefix):len(prefix)]); !bytes.Equal(got, want) {
			t.Fatalf("%T: failed growth", p)
		}
	}
}
