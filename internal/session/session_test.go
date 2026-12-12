package session

import (
	"bytes"
	"encoding/binary"
	"errors"
	"hash/crc32"
	"reflect"
	"testing"

	"github.com/aasheesh/continuum/internal/protocol"
)

func newTestState() State {
	st := New(42, uint64(1e9), 128)
	st.ClientID[0] = 0xaa
	st.Generation = 7
	st.ExpectedIn = 5
	st.AckDigest = 123
	st.LastAckSent = 4
	st.NextOut = 3
	st.OutDigest = 456
	st.LastAckedOut = 2
	st.NextSendAt = 987654321
	st.Flags = FlagPendingAck | FlagWelcomed
	st.Partial = []byte{1, 2, 3}
	st.Out = []byte{4, 5}
	return st
}

func fixSnapshotCRC(b []byte) {
	binary.LittleEndian.PutUint32(b[len(b)-4:], crc32.Checksum(b[:len(b)-4], crcTable))
}

func TestSnapshotRoundTrip(t *testing.T) {
	st := newTestState()
	b, err := st.Encode(protocol.MaxFrame, 64<<10)
	if err != nil {
		t.Fatalf("encode: %v", err)
	}
	got, err := Decode(b, protocol.MaxFrame, 64<<10, protocol.Version)
	if err != nil {
		t.Fatalf("decode: %v", err)
	}
	if !reflect.DeepEqual(st, got) {
		t.Fatalf("roundtrip mismatch\nwant=%+v\ngot =%+v", st, got)
	}
	if !got.PendingAck() || !got.Welcomed() || got.Drain() {
		t.Fatalf("flags=%v", got.Flags)
	}
}

func TestSnapshotRejectsMalformed(t *testing.T) {
	st := newTestState()
	base, err := st.Encode(protocol.MaxFrame, 64<<10)
	if err != nil {
		t.Fatal(err)
	}

	if _, err := Decode(base[:FixedSize-1], protocol.MaxFrame, 64<<10, protocol.Version); !errors.Is(err, ErrSnapshotShort) {
		t.Fatalf("short err=%v", err)
	}

	badMagic := append([]byte(nil), base...)
	badMagic[0] ^= 0xff
	fixSnapshotCRC(badMagic)
	if _, err := Decode(badMagic, protocol.MaxFrame, 64<<10, protocol.Version); !errors.Is(err, ErrSnapshotMagic) {
		t.Fatalf("magic err=%v", err)
	}

	badVersion := append([]byte(nil), base...)
	badVersion[2]++
	fixSnapshotCRC(badVersion)
	if _, err := Decode(badVersion, protocol.MaxFrame, 64<<10, protocol.Version); !errors.Is(err, ErrSnapshotVersion) {
		t.Fatalf("version err=%v", err)
	}

	badProtocol := append([]byte(nil), base...)
	binary.LittleEndian.PutUint16(badProtocol[4:6], protocol.Version+1)
	fixSnapshotCRC(badProtocol)
	if _, err := Decode(badProtocol, protocol.MaxFrame, 64<<10, protocol.Version); !errors.Is(err, ErrSnapshotVersion) {
		t.Fatalf("protocol err=%v", err)
	}

	badCRC := append([]byte(nil), base...)
	badCRC[len(badCRC)-1] ^= 0xff
	if _, err := Decode(badCRC, protocol.MaxFrame, 64<<10, protocol.Version); !errors.Is(err, ErrSnapshotCRC) {
		t.Fatalf("crc err=%v", err)
	}

	if _, err := Decode(base, protocol.MaxFrame, 1, protocol.Version); !errors.Is(err, ErrSnapshotBounds) {
		t.Fatalf("out bound err=%v", err)
	}
	if _, err := Decode(base, 2, 64<<10, protocol.Version); !errors.Is(err, ErrSnapshotBounds) {
		t.Fatalf("partial bound err=%v", err)
	}

	// Declared lengths must exactly account for the snapshot body.
	badLen := append([]byte(nil), base...)
	binary.LittleEndian.PutUint32(badLen[112:116], 6)
	fixSnapshotCRC(badLen)
	if _, err := Decode(badLen, protocol.MaxFrame, 64<<10, protocol.Version); !errors.Is(err, ErrSnapshotBounds) {
		t.Fatalf("length err=%v", err)
	}
}

func TestSnapshotRejectsInvalidState(t *testing.T) {
	st := newTestState()
	base, err := st.Encode(protocol.MaxFrame, 64<<10)
	if err != nil {
		t.Fatal(err)
	}

	cases := []struct {
		name   string
		mutate func([]byte)
	}{
		{"zero-interval", func(b []byte) { binary.LittleEndian.PutUint64(b[92:100], 0) }},
		{"huge-interval", func(b []byte) { binary.LittleEndian.PutUint64(b[92:100], uint64(61e9)) }},
		{"zero-payload", func(b []byte) { binary.LittleEndian.PutUint32(b[100:104], 0) }},
		{"huge-payload", func(b []byte) { binary.LittleEndian.PutUint32(b[100:104], 16*1024+1) }},
		{"ack-ahead", func(b []byte) { binary.LittleEndian.PutUint64(b[52:60], 6) }},
		{"out-acked-ahead", func(b []byte) { binary.LittleEndian.PutUint64(b[76:84], 4) }},
	}
	for _, tc := range cases {
		b := append([]byte(nil), base...)
		tc.mutate(b)
		fixSnapshotCRC(b)
		if _, err := Decode(b, protocol.MaxFrame, 64<<10, protocol.Version); !errors.Is(err, ErrSnapshotState) {
			t.Fatalf("%s err=%v", tc.name, err)
		}
	}
}

func TestEncodeHonoursLimits(t *testing.T) {
	st := newTestState()
	st.Out = bytes.Repeat([]byte{1}, 10)
	if _, err := st.Encode(protocol.MaxFrame, 9); !errors.Is(err, ErrSnapshotBounds) {
		t.Fatalf("out limit err=%v", err)
	}
	st.Out = nil
	st.Partial = bytes.Repeat([]byte{1}, 10)
	if _, err := st.Encode(9, 64<<10); !errors.Is(err, ErrSnapshotBounds) {
		t.Fatalf("partial limit err=%v", err)
	}
}

func TestFlagHelpers(t *testing.T) {
	var st State
	st.SetFlag(FlagDrain, true)
	st.SetFlag(FlagPendingAck, true)
	if !st.Drain() || !st.PendingAck() || st.PeerClosed() {
		t.Fatalf("flags=%v", st.Flags)
	}
	st.SetFlag(FlagDrain, false)
	if st.Drain() {
		t.Fatal("clear flag failed")
	}
}
