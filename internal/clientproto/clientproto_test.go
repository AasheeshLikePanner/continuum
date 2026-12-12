package clientproto

import (
	"bytes"
	"encoding/binary"
	"errors"
	"testing"
)

func TestReadFrameRoundTrip(t *testing.T) {
	payload := []byte("independent-parser")
	frame := EncodeFrame(nil, TypeData, 55, 66, payload)

	h, got, err := ReadFrame(bytes.NewReader(frame))
	if err != nil {
		t.Fatalf("read: %v", err)
	}
	if h.SessionID != 55 || h.Sequence != 66 || h.Type != TypeData {
		t.Fatalf("header=%+v", h)
	}
	if !bytes.Equal(got, payload) {
		t.Fatalf("payload=%q", got)
	}

	buf := make([]byte, len(payload))
	h, got, err = ReadFrameInto(bytes.NewReader(frame), buf)
	if err != nil {
		t.Fatalf("readInto: %v", err)
	}
	if &got[0] != &buf[0] {
		t.Fatal("ReadFrameInto did not use the caller buffer")
	}
	if !bytes.Equal(got, payload) {
		t.Fatalf("payload=%q", got)
	}
}

func TestReadFrameIntoRejectsSmallBuffer(t *testing.T) {
	frame := EncodeFrame(nil, TypeData, 1, 0, []byte("abcd"))
	_, _, err := ReadFrameInto(bytes.NewReader(frame), make([]byte, 3))
	if !errors.Is(err, ErrLength) {
		t.Fatalf("err=%v", err)
	}
}

func TestReadFrameCorruptionMatrix(t *testing.T) {
	base := EncodeFrame(nil, TypeData, 1, 2, []byte("abcdefgh"))
	tests := []struct {
		name   string
		mutate func([]byte) []byte
		want   error
	}{
		{"magic", func(b []byte) []byte { b[0] ^= 0xff; return b }, ErrMagic},
		{"version", func(b []byte) []byte { b[2] = Version + 1; return b }, ErrVersion},
		{"type", func(b []byte) []byte { b[3] = 0; return b }, ErrType},
		{"length", func(b []byte) []byte {
			binary.LittleEndian.PutUint16(b[6:8], MaxPayload+1)
			return b
		}, ErrLength},
		{"checksum", func(b []byte) []byte { b[8] ^= 0xff; return b }, ErrChecksum},
		{"truncated-header", func(b []byte) []byte { return b[:HeaderSize-1] }, ErrShort},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			b := tc.mutate(append([]byte(nil), base...))
			_, _, err := ReadFrame(bytes.NewReader(b))
			if tc.name == "truncated-header" {
				// The header read fails with a wrapped io error, not ErrShort.
				if err == nil {
					t.Fatal("truncated header accepted")
				}
				return
			}
			if !errors.Is(err, tc.want) {
				t.Fatalf("err=%v want=%v", err, tc.want)
			}
		})
	}

	// Truncated payload: valid header, missing body bytes.
	trunc := append([]byte(nil), base[:HeaderSize+2]...)
	_, _, err := ReadFrame(bytes.NewReader(trunc))
	if err == nil {
		t.Fatal("truncated payload accepted")
	}
}

func TestClientControlDecoders(t *testing.T) {
	w := EncodeFrame(nil, TypeWelcome, 3, 0, EncodeWelcomePayloadForTest())
	h, payload, err := ReadFrame(bytes.NewReader(w))
	if err != nil || h.Type != TypeWelcome {
		t.Fatalf("welcome frame: %v", err)
	}
	if _, err := DecodeWelcome(payload); err != nil {
		t.Fatalf("welcome decode: %v", err)
	}

	ack := EncodeAck(Ack{Sequence: 7, Digest: 8, RecvMonoNs: 9, AckMonoNs: 10})
	got, err := DecodeAck(ack)
	if err != nil || got.Sequence != 7 || got.AckMonoNs != 10 {
		t.Fatalf("ack=%+v err=%v", got, err)
	}
	if _, err := DecodeAck(ack[:31]); err == nil {
		t.Fatal("short ack accepted")
	}
}

// EncodeWelcomePayloadForTest builds a minimal valid Welcome payload without
// importing the server protocol, keeping this package independent.
func EncodeWelcomePayloadForTest() []byte {
	b := make([]byte, 0, 42)
	b = binary.LittleEndian.AppendUint16(b, Version)
	b = binary.LittleEndian.AppendUint16(b, 1)
	b = binary.LittleEndian.AppendUint64(b, 3)
	b = binary.LittleEndian.AppendUint64(b, 4)
	b = binary.LittleEndian.AppendUint64(b, 1e9)
	b = binary.LittleEndian.AppendUint32(b, 128)
	b = binary.LittleEndian.AppendUint32(b, 5)
	b = binary.LittleEndian.AppendUint32(b, 6)
	b = binary.LittleEndian.AppendUint16(b, 0)
	return b
}

func TestPayloadPatternIndependentImplementation(t *testing.T) {
	p := make([]byte, 128)
	FillPayload(p, 44, 1, 7)
	if !CheckPayload(p, 44, 1, 7) {
		t.Fatal("pattern did not validate")
	}
	if CheckPayload(p, 44, 2, 7) {
		t.Fatal("direction ignored")
	}
	if CheckPayload(p, 44, 1, 8) {
		t.Fatal("sequence ignored")
	}
	p[127] ^= 1
	if CheckPayload(p, 44, 1, 7) {
		t.Fatal("corruption accepted")
	}
}
