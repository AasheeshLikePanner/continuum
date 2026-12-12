package protocol

import (
	"bytes"
	"encoding/binary"
	"errors"
	"hash/crc32"
	"reflect"
	"testing"
)

func validFrame(typ uint8, session, seq uint64, payload []byte) []byte {
	return AppendFrame(nil, typ, 0, session, seq, payload)
}

func TestDecodeHeaderValidation(t *testing.T) {
	base := validFrame(TypeData, 7, 9, []byte("hello"))

	tests := []struct {
		name   string
		mutate func([]byte) []byte
		want   error
	}{
		{"valid", func(b []byte) []byte { return b }, nil},
		{"short", func(b []byte) []byte { return b[:HeaderSize-1] }, ErrShortFrame},
		{"magic", func(b []byte) []byte { b[0] ^= 0xff; return b }, ErrBadMagic},
		{"version", func(b []byte) []byte { b[2] = Version + 1; return b }, ErrBadVersion},
		{"type-zero", func(b []byte) []byte { b[3] = 0; return b }, ErrBadType},
		{"type-high", func(b []byte) []byte { b[3] = TypeError + 1; return b }, ErrBadType},
		{"length", func(b []byte) []byte {
			binary.LittleEndian.PutUint16(b[6:8], MaxPayload+1)
			return b
		}, ErrPayloadTooBig},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			b := tc.mutate(append([]byte(nil), base...))
			_, err := DecodeHeader(b)
			if !errors.Is(err, tc.want) {
				t.Fatalf("err=%v want=%v", err, tc.want)
			}
		})
	}
}

func TestParseFrameCorruptionAndTrailingData(t *testing.T) {
	payload := []byte{1, 2, 3, 4}
	frame := validFrame(TypeData, 1, 2, payload)
	trailing := append(append([]byte(nil), frame...), 0xaa, 0xbb)

	h, got, rest, err := ParseFrame(trailing)
	if err != nil {
		t.Fatalf("parse: %v", err)
	}
	if h.Type != TypeData || h.SessionID != 1 || h.Sequence != 2 {
		t.Fatalf("header=%+v", h)
	}
	if !bytes.Equal(got, payload) {
		t.Fatalf("payload=%v want=%v", got, payload)
	}
	if !bytes.Equal(rest, []byte{0xaa, 0xbb}) {
		t.Fatalf("rest=%v", rest)
	}

	corrupt := append([]byte(nil), frame...)
	corrupt[HeaderSize] ^= 0xff
	if _, _, _, err := ParseFrame(corrupt); !errors.Is(err, ErrChecksum) {
		t.Fatalf("checksum err=%v", err)
	}

	shortBody := append([]byte(nil), frame[:HeaderSize]...)
	binary.LittleEndian.PutUint16(shortBody[6:8], 4)
	if _, _, _, err := ParseFrame(shortBody); !errors.Is(err, ErrShortFrame) {
		t.Fatalf("short err=%v", err)
	}
}

func TestAppendFrameRejectsOversizeAndBadType(t *testing.T) {
	dst := []byte("prefix")
	out := AppendFrame(dst, TypeData, 0, 1, 1, make([]byte, MaxPayload+1))
	if string(out) != string(dst) {
		t.Fatalf("oversize payload altered destination")
	}
	out = AppendFrame(dst, TypeError+1, 0, 1, 1, []byte("x"))
	if string(out) != string(dst) {
		t.Fatalf("bad type altered destination")
	}
}

func TestControlPayloadRoundTrips(t *testing.T) {
	w := Welcome{
		ProtocolVersion: Version, SnapshotVersion: 1, SessionID: 11, ServerCookie: 22,
		IntervalNanos: 1e9, PayloadBytes: 128, PID: 33, Incarnation: 4, Build: "build-a",
	}
	gotW, err := DecodeWelcome(w.Encode())
	if err != nil || !reflect.DeepEqual(w, gotW) {
		t.Fatalf("welcome=%+v err=%v", gotW, err)
	}

	m := Migrated{ServerCookie: 22, PID: 33, Incarnation: 4, Build: "build-b"}
	gotM, err := DecodeMigrated(m.Encode())
	if err != nil || !reflect.DeepEqual(m, gotM) {
		t.Fatalf("migrated=%+v err=%v", gotM, err)
	}

	hello := Hello{Build: "loadgen"}
	hello.ClientID[0] = 9
	gotH, err := DecodeHello(hello.Encode())
	if err != nil || !reflect.DeepEqual(hello, gotH) {
		t.Fatalf("hello=%+v err=%v", gotH, err)
	}

	end := EndPayload{NextSequence: 5, Digest: 6, Frames: 5, Bytes: 640}
	gotE, err := DecodeEnd(end.Encode())
	if err != nil || gotE != end {
		t.Fatalf("end=%+v err=%v", gotE, err)
	}

	ack := AckPayload{Sequence: 8, Digest: 9, RecvMonoNs: 123, AckMonoNs: 456}
	gotA, err := DecodeAck(ack.Encode())
	if err != nil || gotA != ack {
		t.Fatalf("ack=%+v err=%v", gotA, err)
	}
}

func TestControlPayloadMalformed(t *testing.T) {
	if _, err := DecodeWelcome(make([]byte, 41)); err == nil {
		t.Fatal("short welcome accepted")
	}
	// Declared build length disagrees with the payload length.
	b := Welcome{Build: "x"}.Encode()
	binary.LittleEndian.PutUint16(b[40:42], 2)
	if _, err := DecodeWelcome(b); err == nil {
		t.Fatal("welcome length mismatch accepted")
	}
	if _, err := DecodeMigrated(make([]byte, 17)); err == nil {
		t.Fatal("short migrated accepted")
	}
	if _, err := DecodeHello(make([]byte, 17)); err == nil {
		t.Fatal("short hello accepted")
	}
	hb := Hello{Build: "x"}.Encode()
	binary.LittleEndian.PutUint16(hb[16:18], 2)
	if _, err := DecodeHello(hb); err == nil {
		t.Fatal("hello length mismatch accepted")
	}
	if _, err := DecodeEnd(make([]byte, 31)); err == nil {
		t.Fatal("short end accepted")
	}
	if _, err := DecodeAck(make([]byte, 16)); err == nil {
		t.Fatal("short ack accepted")
	}
}

func TestFillCheckPayload(t *testing.T) {
	for _, n := range []int{0, 1, 128, 4096} {
		p := make([]byte, n)
		FillPayload(p, 1234, DirClientToServer, 99)
		if !CheckPayload(p, 1234, DirClientToServer, 99) {
			t.Fatalf("size %d did not validate", n)
		}
		if n > 0 {
			p[0] ^= 0x80
			if CheckPayload(p, 1234, DirClientToServer, 99) {
				t.Fatalf("size %d corrupt payload accepted", n)
			}
		}
	}
	if CheckPayload([]byte{1}, 1234, DirClientToServer, 99) {
		t.Fatal("wrong direction accepted")
	}
}

func TestDigestIsOrderSensitive(t *testing.T) {
	p := []byte("payload")
	a := DigestStep(0xcbf29ce484222325, 1, p)
	b := DigestStep(0xcbf29ce484222325, 2, p)
	if a == b {
		t.Fatal("digest ignored sequence")
	}
	// Swapping two frames must change the rolling digest.
	ab := DigestStep(a, 2, p)
	ba := DigestStep(b, 1, p)
	if ab == ba {
		t.Fatal("digest ignored frame order")
	}
}

func TestFrameSize(t *testing.T) {
	h := Header{Type: TypeData, Length: 12}
	if FrameSize(h) != HeaderSize+12 {
		t.Fatalf("FrameSize=%d", FrameSize(h))
	}
	if crc32.Checksum([]byte("x"), crcTable) == 0 {
		t.Fatal("crc table is degenerate")
	}
}
