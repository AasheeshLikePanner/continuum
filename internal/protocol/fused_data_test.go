package protocol

import (
	"bytes"
	"encoding/binary"
	"hash/crc32"
	"math/rand"
	"slices"
	"testing"
)

// The pre-fusion direct encoder is retained only as a test oracle and paired
// benchmark; unlike the production path it traverses the payload twice.
func separateDataFrame(dst []byte, id, seq uint64, dir uint8, n int, d uint64) ([]byte, uint64) {
	offset := len(dst)
	dst = slices.Grow(dst, HeaderSize+n)
	dst = dst[:offset+HeaderSize+n]
	h, p := dst[offset:offset+HeaderSize], dst[offset+HeaderSize:]
	FillPayload(p, id, dir, seq)
	binary.LittleEndian.PutUint16(h[0:2], Magic)
	h[2], h[3], h[4], h[5] = Version, TypeData, 0, 0
	binary.LittleEndian.PutUint16(h[6:8], uint16(n))
	binary.LittleEndian.PutUint32(h[8:12], crc32.Checksum(p, crcTable))
	binary.LittleEndian.PutUint64(h[12:20], id)
	binary.LittleEndian.PutUint64(h[20:28], seq)
	return dst, DigestStep(d, seq, p)
}

func TestFusedDataFrameEquivalence(t *testing.T) {
	r := rand.New(rand.NewSource(99))
	for i := 0; i < 10000; i++ {
		id, seq, digest := r.Uint64(), r.Uint64(), r.Uint64()
		n := r.Intn(MaxPayload+1)
		dir := uint8(1+i%2)
		want, wd := separateDataFrame([]byte("prefix"), id, seq, dir, n, digest)
		got, gd, ok := AppendDataFrame([]byte("prefix"), id, seq, dir, n, digest)
		if !ok || wd != gd || !bytes.Equal(want, got) {
			t.Fatalf("case %d size %d: changed frame or digest", i, n)
		}
	}
}

func BenchmarkFusedDataFrame128(b *testing.B) {
	for _, fused := range []bool{false, true} {
		name := "separate"
		if fused { name = "fused" }
		b.Run(name, func(b *testing.B) {
			buf := make([]byte, 0, HeaderSize+128)
			d := InitialDigest()
			b.ReportAllocs()
			b.ResetTimer()
			for i:=0;i<b.N;i++ {
				if fused {
					buf,d,_ = AppendDataFrame(buf[:0],123,uint64(i),1,128,d)
				} else {
					buf,d = separateDataFrame(buf[:0],123,uint64(i),1,128,d)
				}
			}
			directBenchmarkFrame,directBenchmarkDigest=buf,d
		})
	}
}
