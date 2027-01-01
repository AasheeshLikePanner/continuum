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
	i := 0
	for ; i+4 <= len(p); i += 4 {
		x0 := x + 0x9e3779b97f4a7c15
		x1 := x0 + 0x9e3779b97f4a7c15
		x2 := x1 + 0x9e3779b97f4a7c15
		x3 := x2 + 0x9e3779b97f4a7c15
		x = x3
		z0 := x0
		z1 := x1
		z2 := x2
		z3 := x3
		z0 = (z0 ^ (z0 >> 30)) * 0xbf58476d1ce4e5b9
		z1 = (z1 ^ (z1 >> 30)) * 0xbf58476d1ce4e5b9
		z2 = (z2 ^ (z2 >> 30)) * 0xbf58476d1ce4e5b9
		z3 = (z3 ^ (z3 >> 30)) * 0xbf58476d1ce4e5b9
		z0 = (z0 ^ (z0 >> 27)) * 0x94d049bb133111eb
		z1 = (z1 ^ (z1 >> 27)) * 0x94d049bb133111eb
		z2 = (z2 ^ (z2 >> 27)) * 0x94d049bb133111eb
		z3 = (z3 ^ (z3 >> 27)) * 0x94d049bb133111eb
		z0 ^= z0 >> 31
		z1 ^= z1 >> 31
		z2 ^= z2 >> 31
		z3 ^= z3 >> 31
		c0 := byte(z0 >> 24)
		c1 := byte(z1 >> 24)
		c2 := byte(z2 >> 24)
		c3 := byte(z3 >> 24)
		p[i] = c0
		p[i+1] = c1
		p[i+2] = c2
		p[i+3] = c3
		d = (d ^ uint64(c0)) * fnvPrime
		d = (d ^ uint64(c1)) * fnvPrime
		d = (d ^ uint64(c2)) * fnvPrime
		d = (d ^ uint64(c3)) * fnvPrime
	}
	for ; i < len(p); i++ {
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
