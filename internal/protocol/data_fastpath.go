package protocol

import (
	"encoding/binary"
	"hash/crc32"
	"slices"
)

// CheckPayloadAndDigest validates every byte and computes the identical rolling
// FNV digest in one pass. On a mismatch return the unchanged digest.
func CheckPayloadAndDigest(d uint64, payload []byte, sessionID uint64, dir uint8, seq uint64) (uint64, bool) {
	original := d
	d = (d ^ seq) * fnvPrime
	x := sessionID ^ (uint64(dir) << 56) ^ (seq * 0x9e3779b97f4a7c15)
	for _, c := range payload {
		x += 0x9e3779b97f4a7c15
		z := x
		z = (z ^ (z >> 30)) * 0xbf58476d1ce4e5b9
		z = (z ^ (z >> 27)) * 0x94d049bb133111eb
		z ^= z >> 31
		if c != byte(z>>24) {
			return original, false
		}
		d = (d ^ uint64(c)) * fnvPrime
	}
	return d, true
}

// AppendDataFrame fills the deterministic DATA payload directly into caller's
// frame buffer and returns the new digest. Output wire bytes match AppendFrame.
// Invalid size leaves both dst and digest unchanged. Caller commits digest and
// sequence only after its send/queue operation succeeds.
func AppendDataFrame(dst []byte, sessionID, seq uint64, dir uint8, n int, d uint64) ([]byte, uint64, bool) {
	if n < 0 || n > MaxPayload {
		return dst, d, false
	}
	offset := len(dst)
	dst = slices.Grow(dst, HeaderSize+n)
	dst = dst[:offset+HeaderSize+n]
	h := dst[offset:offset+HeaderSize]
	p := dst[offset+HeaderSize:]
	// Generate each deterministic byte and fold it into the rolling digest
	// before moving on. CRC32C still covers the complete payload.
	d = (d ^ seq) * fnvPrime
	x := sessionID ^ (uint64(dir) << 56) ^ (seq * 0x9e3779b97f4a7c15)
	for i := range p {
		x += 0x9e3779b97f4a7c15
		z := x
		z = (z ^ (z >> 30)) * 0xbf58476d1ce4e5b9
		z = (z ^ (z >> 27)) * 0x94d049bb133111eb
		z ^= z >> 31
		c := byte(z >> 24)
		p[i] = c
		d = (d ^ uint64(c)) * fnvPrime
	}
	binary.LittleEndian.PutUint16(h[0:2], Magic)
	h[2] = Version
	h[3] = TypeData
	h[4] = 0
	h[5] = 0
	binary.LittleEndian.PutUint16(h[6:8], uint16(n))
	binary.LittleEndian.PutUint32(h[8:12], crc32.Checksum(p, crcTable))
	binary.LittleEndian.PutUint64(h[12:20], sessionID)
	binary.LittleEndian.PutUint64(h[20:28], seq)
	return dst, d, true
}
