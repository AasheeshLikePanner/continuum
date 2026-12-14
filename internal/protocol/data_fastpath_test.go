package protocol

import (
	"bytes"
	"math/rand"
	"testing"
)

func TestDirectDataFrameWireAndDigest(t *testing.T) {
	rng := rand.New(rand.NewSource(78))
	for i := 0; i < 1000; i++ {
		n := rng.Intn(MaxPayload + 1)
		id, seq, d := rng.Uint64(), rng.Uint64(), rng.Uint64()
		dir := uint8(1 + i%2)
		p := make([]byte, n)
		FillPayload(p, id, dir, seq)
		want := AppendFrame([]byte("prefix"), TypeData, 0, id, seq, p)
		wantD := DigestStep(d, seq, p)
		buf := bytes.Repeat([]byte{0xff}, len(want))
		copy(buf, "prefix")
		got, gotD, ok := AppendDataFrame(buf[:6], id, seq, dir, n, d)
		if !ok || gotD != wantD || !bytes.Equal(got, want) {
			t.Fatalf("case %d size %d: wire mismatch", i, n)
		}
		a, ok := CheckPayloadAndDigest(d, p, id, dir, seq)
		if !ok || a != wantD {
			t.Fatal("digest mismatch")
		}
		if n > 0 {
			p[rng.Intn(n)] ^= 0x80
			a, ok = CheckPayloadAndDigest(d, p, id, dir, seq)
			if ok || a != d {
				t.Fatal("invalid data advanced digest")
			}
		}
	}
	for _, n := range []int{-1, MaxPayload + 1} {
		got, d, ok := AppendDataFrame([]byte("x"), 1, 2, 1, n, 3)
		if ok || d != 3 || string(got) != "x" {
			t.Fatal("bad size changed state")
		}
	}
	for _, n := range []int{0, 1, MaxPayload} {
		got, _, ok := AppendDataFrame(nil, 1, 2, 1, n, 3)
		if !ok || len(got) != HeaderSize+n {
			t.Fatal("valid size failed")
		}
	}
}

var directBenchmarkSize = 128
var directBenchmarkDigest uint64
var directBenchmarkFrame []byte

func BenchmarkDirectDataFrame(b *testing.B) {
	for _, direct := range []bool{false, true} {
		name := "original"
		if direct {
			name = "direct"
		}
		b.Run(name, func(b *testing.B) {
			n := directBenchmarkSize
			buf := make([]byte, 0, HeaderSize+n)
			d := InitialDigest()
			b.ReportAllocs()
			b.ResetTimer()
			for i := 0; i < b.N; i++ {
				if direct {
					buf, d, _ = AppendDataFrame(buf[:0], 123, uint64(i), 1, n, d)
				} else {
					p := make([]byte, n)
					FillPayload(p, 123, 1, uint64(i))
					buf = AppendFrame(buf[:0], TypeData, 0, 123, uint64(i), p)
					d = DigestStep(d, uint64(i), p)
				}
			}
			directBenchmarkFrame, directBenchmarkDigest = buf, d
		})
	}
}
