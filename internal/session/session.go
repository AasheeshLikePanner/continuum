// Package session defines the migratable application state of one TCP
// connection. Runtime-only state (fd, epoll token, ready-queue membership)
// deliberately lives in the reactor; this package is the durable snapshot
// between owners.
package session

import (
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
)

const (
	SnapshotVersion = 1
	snapshotMagic   = 0x5343 // "CS" little endian
	// FixedSize is the encoded size of a snapshot with no partial input or
	// pending output.
	FixedSize = 120
)

var crcTable = crc32.MakeTable(crc32.Castagnoli)

var (
	ErrSnapshotShort   = errors.New("session: snapshot too short")
	ErrSnapshotMagic   = errors.New("session: bad snapshot magic")
	ErrSnapshotVersion = errors.New("session: unsupported snapshot version")
	ErrSnapshotBounds  = errors.New("session: snapshot length out of bounds")
	ErrSnapshotCRC     = errors.New("session: snapshot checksum mismatch")
	ErrSnapshotState   = errors.New("session: invalid snapshot state")
)

// Flags describe migratable session conditions that are not derivable from
// byte counts alone.
type Flags uint32

const (
	FlagPeerClosed Flags = 1 << iota // client has sent FIN
	FlagDrain                        // server stream is being finalized
	FlagPendingAck                   // received client data not yet acknowledged
	FlagWelcomed                     // WELCOME has been emitted at least once
	FlagFinalAckVerified             // latest outbound DATA cumulatively acknowledged with matching digest
)

// State is the complete migratable state of one connection. Sequence numbers
// are independent per direction. All lengths are validated before use.
type State struct {
	ProtocolVersion uint16
	SessionID       uint64
	ClientID        [16]byte
	Generation      uint32

	// Inbound (client -> server) stream.
	ExpectedIn uint64 // next client DATA sequence to accept
	AckDigest  uint64 // rolling digest over all accepted client payloads
	LastAckSent uint64 // highest client sequence acknowledged back to client

	// Outbound (server -> client) stream.
	NextOut     uint64 // next server DATA sequence to originate
	OutDigest   uint64 // rolling digest over all originated server payloads
	LastAckedOut uint64 // highest server sequence acknowledged by client

	// NextSendAt is CLOCK_MONOTONIC nanoseconds, shared by all processes on
	// this host. It is absolute so a new owner preserves the send schedule.
	NextSendAt    int64
	IntervalNanos uint64
	PayloadBytes  uint32
	Flags         Flags

	Partial []byte // unparsed inbound bytes (a partial frame)
	Out     []byte // unwritten outbound bytes; already-written bytes are removed
}

func New(sessionID uint64, intervalNanos uint64, payloadBytes uint32) State {
	return State{
		ProtocolVersion: 1,
		SessionID:       sessionID,
		IntervalNanos:   intervalNanos,
		PayloadBytes:    payloadBytes,
		AckDigest:       0xcbf29ce484222325,
		OutDigest:       0xcbf29ce484222325,
	}
}

// PeerClosed reports whether the peer has half-closed its write side.
func (s *State) PeerClosed() bool { return s.Flags&FlagPeerClosed != 0 }
func (s *State) Drain() bool      { return s.Flags&FlagDrain != 0 }
func (s *State) PendingAck() bool { return s.Flags&FlagPendingAck != 0 }
func (s *State) Welcomed() bool   { return s.Flags&FlagWelcomed != 0 }

func (s *State) SetFlag(f Flags, on bool) {
	if on {
		s.Flags |= f
	} else {
		s.Flags &^= f
	}
}

// Encode serializes the state into a self-validating snapshot. The returned
// slice is newly allocated; callers may hand ownership to the migration layer.
func (s *State) Encode(maxPartial, maxOut int) ([]byte, error) {
	return s.AppendSnapshot(nil,maxPartial,maxOut)
}

// AppendSnapshot writes exactly the existing checksummed snapshot format.
// The caller retains ownership of dst, including its prefix. Snapshot
// views stay valid when a later append grows the backing allocation.
func (s *State) AppendSnapshot(dst []byte,maxPartial,maxOut int)([]byte,error){
	if len(s.Partial)>maxPartial||len(s.Out)>maxOut{return dst,ErrSnapshotBounds}
	total:=FixedSize+len(s.Partial)+len(s.Out)
	start:=len(dst)
	dst=append(dst,make([]byte,total)...)
	b:=dst[start:]
	binary.LittleEndian.PutUint16(b[0:2], snapshotMagic)
	binary.LittleEndian.PutUint16(b[2:4], SnapshotVersion)
	binary.LittleEndian.PutUint16(b[4:6], s.ProtocolVersion)
	binary.LittleEndian.PutUint16(b[6:8], 0)
	binary.LittleEndian.PutUint64(b[8:16], s.SessionID)
	copy(b[16:32], s.ClientID[:])
	binary.LittleEndian.PutUint32(b[32:36], s.Generation)
	binary.LittleEndian.PutUint64(b[36:44], s.ExpectedIn)
	binary.LittleEndian.PutUint64(b[44:52], s.AckDigest)
	binary.LittleEndian.PutUint64(b[52:60], s.LastAckSent)
	binary.LittleEndian.PutUint64(b[60:68], s.NextOut)
	binary.LittleEndian.PutUint64(b[68:76], s.OutDigest)
	binary.LittleEndian.PutUint64(b[76:84], s.LastAckedOut)
	binary.LittleEndian.PutUint64(b[84:92], uint64(s.NextSendAt))
	binary.LittleEndian.PutUint64(b[92:100], s.IntervalNanos)
	binary.LittleEndian.PutUint32(b[100:104], s.PayloadBytes)
	binary.LittleEndian.PutUint32(b[104:108], uint32(s.Flags))
	binary.LittleEndian.PutUint32(b[108:112], uint32(len(s.Partial)))
	binary.LittleEndian.PutUint32(b[112:116], uint32(len(s.Out)))
	off := 116
	copy(b[off:], s.Partial)
	off += len(s.Partial)
	copy(b[off:], s.Out)
	off += len(s.Out)
	binary.LittleEndian.PutUint32(b[off:off+4], crc32.Checksum(b[:off], crcTable))
	return dst, nil
}

// Decode validates a snapshot fully before returning any state. Limits are
// supplied by the caller so a receiver's configured bounds are authoritative.
func Decode(b []byte, maxPartial, maxOut int, expectProtocol uint16) (State, error) {
	var s State
	if len(b) < FixedSize {
		return s, ErrSnapshotShort
	}
	if binary.LittleEndian.Uint16(b[0:2]) != snapshotMagic {
		return s, ErrSnapshotMagic
	}
	if v := binary.LittleEndian.Uint16(b[2:4]); v != SnapshotVersion {
		return s, fmt.Errorf("%w: %d", ErrSnapshotVersion, v)
	}
	body := len(b) - 4
	got := binary.LittleEndian.Uint32(b[body:])
	if crc32.Checksum(b[:body], crcTable) != got {
		return s, ErrSnapshotCRC
	}
	s.ProtocolVersion = binary.LittleEndian.Uint16(b[4:6])
	if expectProtocol != 0 && s.ProtocolVersion != expectProtocol {
		return s, fmt.Errorf("%w: protocol %d", ErrSnapshotVersion, s.ProtocolVersion)
	}
	s.SessionID = binary.LittleEndian.Uint64(b[8:16])
	copy(s.ClientID[:], b[16:32])
	s.Generation = binary.LittleEndian.Uint32(b[32:36])
	s.ExpectedIn = binary.LittleEndian.Uint64(b[36:44])
	s.AckDigest = binary.LittleEndian.Uint64(b[44:52])
	s.LastAckSent = binary.LittleEndian.Uint64(b[52:60])
	s.NextOut = binary.LittleEndian.Uint64(b[60:68])
	s.OutDigest = binary.LittleEndian.Uint64(b[68:76])
	s.LastAckedOut = binary.LittleEndian.Uint64(b[76:84])
	s.NextSendAt = int64(binary.LittleEndian.Uint64(b[84:92]))
	s.IntervalNanos = binary.LittleEndian.Uint64(b[92:100])
	s.PayloadBytes = binary.LittleEndian.Uint32(b[100:104])
	s.Flags = Flags(binary.LittleEndian.Uint32(b[104:108]))
	partialLen := int(binary.LittleEndian.Uint32(b[108:112]))
	outLen := int(binary.LittleEndian.Uint32(b[112:116]))
	if partialLen < 0 || outLen < 0 || partialLen > maxPartial || outLen > maxOut {
		return s, ErrSnapshotBounds
	}
	if len(b) != FixedSize+partialLen+outLen {
		return s, ErrSnapshotBounds
	}
	if s.PayloadBytes == 0 || s.PayloadBytes > 16*1024 {
		return s, ErrSnapshotState
	}
	if s.IntervalNanos == 0 || s.IntervalNanos > uint64(60*1e9) {
		return s, ErrSnapshotState
	}
	if s.LastAckSent+1 > s.ExpectedIn && s.ExpectedIn != 0 {
		return s, ErrSnapshotState
	}
	if s.LastAckedOut > s.NextOut {
		return s, ErrSnapshotState
	}
	if s.Flags&FlagFinalAckVerified!=0 && (s.NextOut==0 || s.LastAckedOut!=s.NextOut-1) {return s,ErrSnapshotState}
	off := 116
	if partialLen > 0 {
		s.Partial = append([]byte(nil), b[off:off+partialLen]...)
		off += partialLen
	}
	if outLen > 0 {
		s.Out = append([]byte(nil), b[off:off+outLen]...)
	}
	return s, nil
}
