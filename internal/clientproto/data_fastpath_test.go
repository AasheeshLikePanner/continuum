package clientproto

import (
	"bytes"
	"math/rand"
	"testing"
)

func TestAppendDataFrameMatchesIndependentPath(t *testing.T) {
	r := rand.New(rand.NewSource(123))
	for i := 0; i < 2000; i++ {
		id, seq, d := r.Uint64(), r.Uint64(), r.Uint64()
		n := r.Intn(MaxPayload + 1)
		dir := uint8(1 + i%2)
		p := make([]byte, n)
		FillPayload(p, id, dir, seq)
		want := EncodeFrame([]byte("prefix"), TypeData, id, seq, p)
		wantDigest := DigestStep(d, seq, p)
		got, gotDigest, ok := AppendDataFrame([]byte("prefix"), id, seq, dir, n, d)
		if !ok || gotDigest != wantDigest || !bytes.Equal(want, got) {
			t.Fatalf("case %d size %d: changed frame or digest", i, n)
		}
		digest, ok := CheckPayloadAndDigest(d, p, id, dir, seq)
		if !ok || digest != wantDigest {
			t.Fatalf("case %d size %d: fused check digest mismatch", i, n)
		}
		if n > 0 {
			p[r.Intn(n)] ^= 0x80
			digest, ok = CheckPayloadAndDigest(d, p, id, dir, seq)
			if ok || digest != d {
				t.Fatalf("case %d size %d: corrupted payload advanced digest", i, n)
			}
			if CheckPayload(p, id, dir, seq) {
				t.Fatalf("case %d size %d: separate check accepted corruption", i, n)
			}
		}
	}
	for _, n := range []int{-1, MaxPayload + 1} {
		got, d, ok := AppendDataFrame([]byte("x"), 1, 2, DirClientToServer, n, 3)
		if ok || d != 3 || string(got) != "x" {
			t.Fatal("invalid size changed frame or digest")
		}
	}
	for _, n := range []int{0, 1, 128, MaxPayload} {
		got, _, ok := AppendDataFrame(nil, 1, 2, DirClientToServer, n, 3)
		if !ok || len(got) != HeaderSize+n {
			t.Fatal("valid size did not encode a complete frame")
		}
	}
}

var (
	benchFrame  []byte
	benchDigest uint64
)

// BenchmarkVerifierDataFrame128 compares the verifier's separate path
// (FillPayload + EncodeFrame + DigestStep) with the fused one-pass encoder.
func BenchmarkVerifierDataFrame128(b *testing.B) {
	for _, fused := range []bool{false, true} {
		name := "separate"
		if fused {
			name = "fused"
		}
		b.Run(name, func(b *testing.B) {
			buf := make([]byte, 0, HeaderSize+128)
			p := make([]byte, 128)
			d := InitialDigest()
			b.ReportAllocs()
			for i := 0; i < b.N; i++ {
				seq := uint64(i)
				if fused {
					buf, d, _ = AppendDataFrame(buf[:0], 123, seq, DirClientToServer, 128, d)
				} else {
					FillPayload(p, 123, DirClientToServer, seq)
					buf = EncodeFrame(buf[:0], TypeData, 123, seq, p)
					d = DigestStep(d, seq, p)
				}
			}
			benchFrame, benchDigest = buf, d
		})
	}
}

// BenchmarkVerifierCheckPayload128 compares separate pattern validation and
// digest folding with the fused one-pass verifier path.
func BenchmarkVerifierCheckPayload128(b *testing.B) {
	const id, dir = uint64(123), uint8(DirServerToClient)
	payloads := make([][]byte, 64)
	for i := range payloads {
		payloads[i] = make([]byte, 128)
		FillPayload(payloads[i], id, dir, uint64(i))
	}
	for _, fused := range []bool{false, true} {
		name := "separate"
		if fused {
			name = "fused"
		}
		b.Run(name, func(b *testing.B) {
			d := InitialDigest()
			b.ReportAllocs()
			for i := 0; i < b.N; i++ {
				idx := i % len(payloads)
				seq := uint64(idx)
				p := payloads[idx]
				if fused {
					var ok bool
					d, ok = CheckPayloadAndDigest(d, p, id, dir, seq)
					if !ok {
						b.Fatal("valid payload rejected")
					}
				} else {
					if !CheckPayload(p, id, dir, seq) {
						b.Fatal("valid payload rejected")
					}
					d = DigestStep(d, seq, p)
				}
			}
			benchDigest = d
		})
	}
}
