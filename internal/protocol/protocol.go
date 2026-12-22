// Package protocol defines Continuum's bounded, versioned application framing.
//
// The wire frame is deliberately small and fixed-width:
//
//	 0  magic      "CN" (2 bytes)
//	 2  version    u8
//	 3  type       u8
//	 4  flags      u8
//	 5  reserved   u8
//	 6  length     u16 little endian (payload bytes)
//	 8  checksum   u32 little endian (CRC32C of payload)
//	12  session    u64 little endian
//	20  sequence   u64 little endian
//
// A reader MUST decode and validate the header before allocating or copying
// payload bytes. Payloads are capped at MaxPayload; there is no negotiation
// that can raise this limit at runtime.
package protocol

import (
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
)

const (
	Magic      = 0x4e43 // "CN" on the wire (little endian u16)
	Version    = 1
	HeaderSize = 28
	MaxPayload = 16 * 1024
	MaxFrame   = HeaderSize + MaxPayload
)

// Frame types.
const (
	TypeHello    uint8 = 1 // client -> server, session field is zero
	TypeWelcome  uint8 = 2 // server -> client, carries session identity
	TypeData     uint8 = 3 // bidirectional payload stream
	TypeAck      uint8 = 4 // cumulative acknowledgement of a data stream
	TypeMigrated uint8 = 5 // server -> client, ownership changed
	TypeEnd      uint8 = 6 // server -> client, end of server stream
	TypeError    uint8 = 7 // server -> client, fatal session error
)

var (
	ErrShortFrame    = errors.New("protocol: short frame")
	ErrBadMagic      = errors.New("protocol: bad magic")
	ErrBadVersion    = errors.New("protocol: unsupported version")
	ErrBadType       = errors.New("protocol: unknown frame type")
	ErrPayloadTooBig = errors.New("protocol: payload exceeds limit")
	ErrChecksum      = errors.New("protocol: payload checksum mismatch")
	ErrBadSession    = errors.New("protocol: session mismatch")
	ErrBadSequence   = errors.New("protocol: sequence mismatch")
	ErrBadPayload    = errors.New("protocol: invalid payload")
	ErrDigest        = errors.New("protocol: rolling digest mismatch")
)

var crcTable = crc32.MakeTable(crc32.Castagnoli)

// Header is a decoded frame header. It is only returned after the fixed
// fields, type and length have been validated.
type Header struct {
	Type      uint8
	Flags     uint8
	Length    uint16
	Checksum  uint32
	SessionID uint64
	Sequence  uint64
}

// FrameSize is the number of bytes a complete frame occupies.
func FrameSize(h Header) int { return HeaderSize + int(h.Length) }

// DecodeHeader validates the fixed part of a frame. It never trusts Length.
func DecodeHeader(b []byte) (Header, error) {
	var h Header
	if len(b) < HeaderSize {
		return h, ErrShortFrame
	}
	if binary.LittleEndian.Uint16(b[0:2]) != Magic {
		return h, ErrBadMagic
	}
	if b[2] != Version {
		return h, fmt.Errorf("%w: got %d", ErrBadVersion, b[2])
	}
	h.Type = b[3]
	if !validType(h.Type) {
		return h, fmt.Errorf("%w: %d", ErrBadType, h.Type)
	}
	h.Flags = b[4]
	h.Length = binary.LittleEndian.Uint16(b[6:8])
	if int(h.Length) > MaxPayload {
		return h, fmt.Errorf("%w: %d", ErrPayloadTooBig, h.Length)
	}
	h.Checksum = binary.LittleEndian.Uint32(b[8:12])
	h.SessionID = binary.LittleEndian.Uint64(b[12:20])
	h.Sequence = binary.LittleEndian.Uint64(b[20:28])
	return h, nil
}

func validType(t uint8) bool { return t >= TypeHello && t <= TypeError }

// ParseFrame decodes one complete frame from b. It returns the header, a
// sub-slice of payload (valid until b is reused), and the remaining bytes.
func ParseFrame(b []byte) (Header, []byte, []byte, error) {
	h, err := DecodeHeader(b)
	if err != nil {
		return h, nil, nil, err
	}
	size := FrameSize(h)
	if len(b) < size {
		return h, nil, nil, ErrShortFrame
	}
	payload := b[HeaderSize:size]
	if crc32.Checksum(payload, crcTable) != h.Checksum {
		return h, nil, nil, ErrChecksum
	}
	return h, payload, b[size:], nil
}

// AppendFrame appends a complete frame to dst and returns the grown slice.
// The caller must enforce a payload limit before calling; AppendFrame rejects
// oversized payloads rather than serializing an allocator hazard.
func AppendFrame(dst []byte, typ uint8, flags uint8, sessionID, sequence uint64, payload []byte) []byte {
	if len(payload) > MaxPayload || !validType(typ) {
		return dst
	}
	var h [HeaderSize]byte
	binary.LittleEndian.PutUint16(h[0:2], Magic)
	h[2] = Version
	h[3] = typ
	h[4] = flags
	binary.LittleEndian.PutUint16(h[6:8], uint16(len(payload)))
	binary.LittleEndian.PutUint32(h[8:12], crc32.Checksum(payload, crcTable))
	binary.LittleEndian.PutUint64(h[12:20], sessionID)
	binary.LittleEndian.PutUint64(h[20:28], sequence)
	dst = append(dst, h[:]...)
	return append(dst, payload...)
}

// FrameLen is the encoded length of one frame with the given payload size.
func FrameLen(payloadLen int) int { return HeaderSize + payloadLen }

// ---- control payload encodings -------------------------------------------------

// Welcome describes the session and server incarnation to a new client.
// Encoding is little endian and length checked on decode.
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

func (w Welcome) Encode() []byte {
	return w.AppendTo(make([]byte, 0, 42+len(w.Build)))
}

// AppendTo appends the Welcome payload without retaining the caller's buffer.
func (w Welcome) AppendTo(b []byte) []byte {
	b = binary.LittleEndian.AppendUint16(b, w.ProtocolVersion)
	b = binary.LittleEndian.AppendUint16(b, w.SnapshotVersion)
	b = binary.LittleEndian.AppendUint64(b, w.SessionID)
	b = binary.LittleEndian.AppendUint64(b, w.ServerCookie)
	b = binary.LittleEndian.AppendUint64(b, w.IntervalNanos)
	b = binary.LittleEndian.AppendUint32(b, w.PayloadBytes)
	b = binary.LittleEndian.AppendUint32(b, w.PID)
	b = binary.LittleEndian.AppendUint32(b, w.Incarnation)
	b = binary.LittleEndian.AppendUint16(b, uint16(len(w.Build)))
	b = append(b, w.Build...)
	return b
}

func DecodeWelcome(b []byte) (Welcome, error) {
	var w Welcome
	if len(b) < 40 {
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
	if len(b) < 42 {
		return w, ErrBadPayload
	}
	n := int(binary.LittleEndian.Uint16(b[40:42]))
	if len(b) != 42+n || n > 256 {
		return w, ErrBadPayload
	}
	w.Build = string(b[42:])
	return w, nil
}

// Migrated announces a new owner process on an existing connection.
type Migrated struct {
	ServerCookie uint64
	PID          uint32
	Incarnation  uint32
	Build        string
}

func (m Migrated) Encode() []byte {
	return m.AppendTo(make([]byte, 0, 18+len(m.Build)))
}

// AppendTo appends the Migrated payload without retaining the caller's buffer.
func (m Migrated) AppendTo(b []byte) []byte {
	b = binary.LittleEndian.AppendUint64(b, m.ServerCookie)
	b = binary.LittleEndian.AppendUint32(b, m.PID)
	b = binary.LittleEndian.AppendUint32(b, m.Incarnation)
	b = binary.LittleEndian.AppendUint16(b, uint16(len(m.Build)))
	b = append(b, m.Build...)
	return b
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

// AckPayload is the cumulative acknowledgement payload. Client-to-server ACKs
// carry only Sequence and Digest and leave the timestamp fields zero;
// server-to-client ACKs populate them. RecvMonoNs and AckMonoNs are absolute
// CLOCK_MONOTONIC readings taken when the server's read
// completed and when the acknowledgement was serialized. Both processes share
// one kernel clock, so the client can attribute observed latency to upstream
// delivery, server processing, and downstream delivery instead of guessing.
type AckPayload struct {
	Sequence   uint64
	Digest     uint64
	RecvMonoNs int64
	AckMonoNs  int64
}

func (a AckPayload) Encode() []byte {
	return a.AppendTo(make([]byte, 0, 32))
}

// AppendTo appends the AckPayload payload without retaining the caller's buffer.
func (a AckPayload) AppendTo(dst []byte) []byte {
	start := len(dst)
	dst = append(dst, make([]byte, 32)...)
	b := dst[start:]
	binary.LittleEndian.PutUint64(b[0:8], a.Sequence)
	binary.LittleEndian.PutUint64(b[8:16], a.Digest)
	binary.LittleEndian.PutUint64(b[16:24], uint64(a.RecvMonoNs))
	binary.LittleEndian.PutUint64(b[24:32], uint64(a.AckMonoNs))
	return dst
}

func DecodeAck(b []byte) (AckPayload, error) {
	if len(b) != 32 {
		return AckPayload{}, ErrBadPayload
	}
	return AckPayload{
		Sequence:   binary.LittleEndian.Uint64(b[0:8]),
		Digest:     binary.LittleEndian.Uint64(b[8:16]),
		RecvMonoNs: int64(binary.LittleEndian.Uint64(b[16:24])),
		AckMonoNs:  int64(binary.LittleEndian.Uint64(b[24:32])),
	}, nil
}

// EndPayload is the final summary of the server-originated stream.
type EndPayload struct {
	NextSequence uint64 // number of DATA frames originated
	Digest       uint64
	Frames       uint64
	Bytes        uint64
}

func (e EndPayload) Encode() []byte {
	return e.AppendTo(make([]byte, 0, 32))
}

// AppendTo appends the EndPayload payload without retaining the caller's buffer.
func (e EndPayload) AppendTo(dst []byte) []byte {
	start := len(dst)
	dst = append(dst, make([]byte, 32)...)
	b := dst[start:]
	binary.LittleEndian.PutUint64(b[0:8], e.NextSequence)
	binary.LittleEndian.PutUint64(b[8:16], e.Digest)
	binary.LittleEndian.PutUint64(b[16:24], e.Frames)
	binary.LittleEndian.PutUint64(b[24:32], e.Bytes)
	return dst
}

func DecodeEnd(b []byte) (EndPayload, error) {
	if len(b) != 32 {
		return EndPayload{}, ErrBadPayload
	}
	return EndPayload{
		NextSequence: binary.LittleEndian.Uint64(b[0:8]),
		Digest:       binary.LittleEndian.Uint64(b[8:16]),
		Frames:       binary.LittleEndian.Uint64(b[16:24]),
		Bytes:        binary.LittleEndian.Uint64(b[24:32]),
	}, nil
}

// Hello carries the client's random identity and build label.
type Hello struct {
	ClientID [16]byte
	Build    string
}

func (h Hello) Encode() []byte {
	b := make([]byte, 0, 18+len(h.Build))
	b = append(b, h.ClientID[:]...)
	b = binary.LittleEndian.AppendUint16(b, uint16(len(h.Build)))
	return append(b, h.Build...)
}

func DecodeHello(b []byte) (Hello, error) {
	var h Hello
	if len(b) < 18 || len(b) > 18+128 {
		return h, ErrBadPayload
	}
	n := int(binary.LittleEndian.Uint16(b[16:18]))
	if len(b) != 18+n {
		return h, ErrBadPayload
	}
	copy(h.ClientID[:], b[:16])
	h.Build = string(b[18:])
	return h, nil
}

// ---- deterministic payloads and rolling digests --------------------------------

// Dir separates the two application streams when seeding deterministic
// payloads. It is not transmitted; both ends derive the direction from context.
const (
	DirClientToServer uint8 = 1
	DirServerToClient uint8 = 2
)

const fnvPrime uint64 = 1099511628211
const fnvOffset uint64 = 14695981039346656037

// InitialDigest is the seed of the rolling FNV-1a stream digest. Both ends
// must start from this value or the first acknowledgement cannot match.
func InitialDigest() uint64 { return fnvOffset }

// DigestStep folds one data frame into a rolling FNV-1a digest. The sequence
// number is folded in first so reordering cannot produce the same digest.
func DigestStep(d, seq uint64, payload []byte) uint64 {
	d ^= seq
	d *= fnvPrime
	for _, c := range payload {
		d ^= uint64(c)
		d *= fnvPrime
	}
	return d
}

// FillPayload writes the deterministic payload for (session, direction, seq).
// It is deterministic across processes and CPU architectures.
func FillPayload(dst []byte, sessionID uint64, dir uint8, seq uint64) {
	x := sessionID ^ (uint64(dir) << 56) ^ (seq * 0x9e3779b97f4a7c15)
	for i := range dst {
		// splitmix64
		x += 0x9e3779b97f4a7c15
		z := x
		z = (z ^ (z >> 30)) * 0xbf58476d1ce4e5b9
		z = (z ^ (z >> 27)) * 0x94d049bb133111eb
		z ^= z >> 31
		dst[i] = byte(z >> 24)
	}
}

// CheckPayload validates a received payload against the expected deterministic
// pattern without allocating.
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
