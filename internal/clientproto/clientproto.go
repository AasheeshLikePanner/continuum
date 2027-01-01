// Package clientproto is an intentionally independent implementation of the
// Continuum wire format used by the load generator. It does not import the
// server's protocol package: a shared encoder bug on both sides would make the
// validator unable to detect that class of corruption.
package clientproto

import (
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"slices"
)

const (
	Magic      = 0x4e43
	Version    = 1
	HeaderSize = 28
	MaxPayload = 16 * 1024
	MaxFrame   = HeaderSize + MaxPayload

	TypeHello    = 1
	TypeWelcome  = 2
	TypeData     = 3
	TypeAck      = 4
	TypeMigrated = 5
	TypeEnd      = 6
	TypeError    = 7
)

var crcTable = crc32.MakeTable(crc32.Castagnoli)

var (
	ErrShort     = errors.New("client: short frame")
	ErrMagic     = errors.New("client: bad magic")
	ErrVersion   = errors.New("client: bad version")
	ErrType      = errors.New("client: bad type")
	ErrLength    = errors.New("client: bad payload length")
	ErrChecksum  = errors.New("client: checksum mismatch")
	ErrPayload   = errors.New("client: payload pattern mismatch")
	ErrSequence  = errors.New("client: sequence violation")
	ErrDigest    = errors.New("client: digest mismatch")
	ErrSession   = errors.New("client: session mismatch")
	ErrBadPayload = errors.New("client: malformed control payload")
)

type Header struct {
	Type      uint8
	Flags     uint8
	Length    uint16
	Checksum  uint32
	SessionID uint64
	Sequence  uint64
}

func ReadFrame(r io.Reader) (Header, []byte, error) {
	var h Header
	var hb [HeaderSize]byte
	if _, err := io.ReadFull(r, hb[:]); err != nil {
		if err == io.EOF {
			return h, nil, io.EOF
		}
		return h, nil, fmt.Errorf("read header: %w", err)
	}
	if binary.LittleEndian.Uint16(hb[0:2]) != Magic {
		return h, nil, ErrMagic
	}
	if hb[2] != Version {
		return h, nil, ErrVersion
	}
	h.Type = hb[3]
	if h.Type < TypeHello || h.Type > TypeError {
		return h, nil, ErrType
	}
	h.Length = binary.LittleEndian.Uint16(hb[6:8])
	if int(h.Length) > MaxPayload {
		return h, nil, ErrLength
	}
	h.Checksum = binary.LittleEndian.Uint32(hb[8:12])
	h.SessionID = binary.LittleEndian.Uint64(hb[12:20])
	h.Sequence = binary.LittleEndian.Uint64(hb[20:28])
	payload := make([]byte, h.Length)
	if _, err := io.ReadFull(r, payload); err != nil {
		return h, nil, fmt.Errorf("read payload: %w", err)
	}
	if crc32.Checksum(payload, crcTable) != h.Checksum {
		return h, nil, ErrChecksum
	}
	return h, payload, nil
}

// ReadFrameInto is ReadFrame with a caller-owned payload buffer. The returned
// payload aliases buf; a steady-state reader can therefore validate frames
// without allocating. It returns ErrLength rather than growing the buffer.
func ReadFrameInto(r io.Reader, buf []byte) (Header, []byte, error) {
	var h Header
	var hb [HeaderSize]byte
	if _, err := io.ReadFull(r, hb[:]); err != nil {
		if err == io.EOF {
			return h, nil, io.EOF
		}
		return h, nil, fmt.Errorf("read header: %w", err)
	}
	if binary.LittleEndian.Uint16(hb[0:2]) != Magic {
		return h, nil, ErrMagic
	}
	if hb[2] != Version {
		return h, nil, ErrVersion
	}
	h.Type = hb[3]
	if h.Type < TypeHello || h.Type > TypeError {
		return h, nil, ErrType
	}
	h.Length = binary.LittleEndian.Uint16(hb[6:8])
	if int(h.Length) > MaxPayload {
		return h, nil, ErrLength
	}
	if int(h.Length) > len(buf) {
		return h, nil, fmt.Errorf("%w: payload %d exceeds buffer %d", ErrLength, h.Length, len(buf))
	}
	h.Checksum = binary.LittleEndian.Uint32(hb[8:12])
	h.SessionID = binary.LittleEndian.Uint64(hb[12:20])
	h.Sequence = binary.LittleEndian.Uint64(hb[20:28])
	payload := buf[:h.Length]
	if _, err := io.ReadFull(r, payload); err != nil {
		return h, nil, fmt.Errorf("read payload: %w", err)
	}
	if crc32.Checksum(payload, crcTable) != h.Checksum {
		return h, nil, ErrChecksum
	}
	return h, payload, nil
}

func EncodeFrame(dst []byte, typ uint8, sessionID, sequence uint64, payload []byte) []byte {
	var h [HeaderSize]byte
	binary.LittleEndian.PutUint16(h[0:2], Magic)
	h[2] = Version
	h[3] = typ
	binary.LittleEndian.PutUint16(h[6:8], uint16(len(payload)))
	binary.LittleEndian.PutUint32(h[8:12], crc32.Checksum(payload, crcTable))
	binary.LittleEndian.PutUint64(h[12:20], sessionID)
	binary.LittleEndian.PutUint64(h[20:28], sequence)
	dst = append(dst, h[:]...)
	return append(dst, payload...)
}

type Welcome struct {
	ProtocolVersion uint16
	SnapshotVersion uint16
	SessionID       uint64
	ServerCookie    uint64
	IntervalNanos   uint64
	PayloadBytes    uint32
	PID             uint32
	Incarnation     uint32
	Build           string
}

func DecodeWelcome(b []byte) (Welcome, error) {
	var w Welcome
	if len(b) < 42 {
		return w, ErrBadPayload
	}
	w.ProtocolVersion = binary.LittleEndian.Uint16(b[0:2])
	w.SnapshotVersion = binary.LittleEndian.Uint16(b[2:4])
	w.SessionID = binary.LittleEndian.Uint64(b[4:12])
	w.ServerCookie = binary.LittleEndian.Uint64(b[12:20])
	w.IntervalNanos = binary.LittleEndian.Uint64(b[20:28])
	w.PayloadBytes = binary.LittleEndian.Uint32(b[28:32])
	w.PID = binary.LittleEndian.Uint32(b[32:36])
	w.Incarnation = binary.LittleEndian.Uint32(b[36:40])
	n := int(binary.LittleEndian.Uint16(b[40:42]))
	if len(b) != 42+n || n > 256 {
		return w, ErrBadPayload
	}
	w.Build = string(b[42:])
	return w, nil
}

type Migrated struct {
	ServerCookie uint64
	PID          uint32
	Incarnation  uint32
	Build        string
}

func DecodeMigrated(b []byte) (Migrated, error) {
	var m Migrated
	if len(b) < 18 {
		return m, ErrBadPayload
	}
	m.ServerCookie = binary.LittleEndian.Uint64(b[0:8])
	m.PID = binary.LittleEndian.Uint32(b[8:12])
	m.Incarnation = binary.LittleEndian.Uint32(b[12:16])
	n := int(binary.LittleEndian.Uint16(b[16:18]))
	if len(b) != 18+n || n > 256 {
		return m, ErrBadPayload
	}
	m.Build = string(b[18:])
	return m, nil
}

type Ack struct {
	Sequence   uint64
	Digest     uint64
	RecvMonoNs int64
	AckMonoNs  int64
}

func DecodeAck(b []byte) (Ack, error) {
	if len(b) != 32 {
		return Ack{}, ErrBadPayload
	}
	return Ack{
		Sequence:   binary.LittleEndian.Uint64(b[0:8]),
		Digest:     binary.LittleEndian.Uint64(b[8:16]),
		RecvMonoNs: int64(binary.LittleEndian.Uint64(b[16:24])),
		AckMonoNs:  int64(binary.LittleEndian.Uint64(b[24:32])),
	}, nil
}

func EncodeAck(a Ack) []byte {
	b := make([]byte, 32)
	binary.LittleEndian.PutUint64(b[0:8], a.Sequence)
	binary.LittleEndian.PutUint64(b[8:16], a.Digest)
	binary.LittleEndian.PutUint64(b[16:24], uint64(a.RecvMonoNs))
	binary.LittleEndian.PutUint64(b[24:32], uint64(a.AckMonoNs))
	return b
}

type End struct {
	NextSequence uint64
	Digest       uint64
	Frames       uint64
	Bytes        uint64
}

func DecodeEnd(b []byte) (End, error) {
	if len(b) != 32 {
		return End{}, ErrBadPayload
	}
	return End{
		NextSequence: binary.LittleEndian.Uint64(b[0:8]),
		Digest:       binary.LittleEndian.Uint64(b[8:16]),
		Frames:       binary.LittleEndian.Uint64(b[16:24]),
		Bytes:        binary.LittleEndian.Uint64(b[24:32]),
	}, nil
}

func EncodeHello(clientID [16]byte, build string) []byte {
	b := make([]byte, 0, 18+len(build))
	b = append(b, clientID[:]...)
	b = binary.LittleEndian.AppendUint16(b, uint16(len(build)))
	return append(b, build...)
}

// AppendDataFrame fills the documented deterministic DATA payload, rolling
// digest and CRC32C in one pass, matching FillPayload + EncodeFrame +
// DigestStep byte for byte. Invalid sizes leave dst and digest unchanged.
// This is the verifier's own independent implementation; it deliberately
// does not import the server protocol package.
func AppendDataFrame(dst []byte, sessionID, seq uint64, dir uint8, n int, d uint64) ([]byte, uint64, bool) {
	if n < 0 || n > MaxPayload {
		return dst, d, false
	}
	offset := len(dst)
	dst = slices.Grow(dst, HeaderSize+n)
	dst = dst[:offset+HeaderSize+n]
	h := dst[offset : offset+HeaderSize]
	p := dst[offset+HeaderSize:]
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

// CheckPayloadAndDigest validates every payload byte against the deterministic
// pattern and folds it into the rolling digest in one pass. On mismatch it
// returns the unchanged digest. It is equivalent to CheckPayload followed by
// DigestStep, without traversing the payload twice.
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

// FillPayload matches the server's documented deterministic generator.
func FillPayload(dst []byte, sessionID uint64, dir uint8, seq uint64) {
	x := sessionID ^ (uint64(dir) << 56) ^ (seq * 0x9e3779b97f4a7c15)
	for i := range dst {
		x += 0x9e3779b97f4a7c15
		z := x
		z = (z ^ (z >> 30)) * 0xbf58476d1ce4e5b9
		z = (z ^ (z >> 27)) * 0x94d049bb133111eb
		z ^= z >> 31
		dst[i] = byte(z >> 24)
	}
}

func CheckPayload(payload []byte, sessionID uint64, dir uint8, seq uint64) bool {
	x := sessionID ^ (uint64(dir) << 56) ^ (seq * 0x9e3779b97f4a7c15)
	for i := range payload {
		x += 0x9e3779b97f4a7c15
		z := x
		z = (z ^ (z >> 30)) * 0xbf58476d1ce4e5b9
		z = (z ^ (z >> 27)) * 0x94d049bb133111eb
		z ^= z >> 31
		if payload[i] != byte(z>>24) {
			return false
		}
	}
	return true
}

const (
	DirClientToServer = 1
	DirServerToClient = 2
)

const fnvPrime = 1099511628211
const fnvOffset = 14695981039346656037

func DigestStep(d, seq uint64, payload []byte) uint64 {
	d ^= seq
	d *= fnvPrime
	for _, c := range payload {
		d ^= uint64(c)
		d *= fnvPrime
	}
	return d
}

func InitialDigest() uint64 { return fnvOffset }
