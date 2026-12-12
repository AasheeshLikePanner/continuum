package migration

import (
	"bytes"
	"encoding/binary"
	"errors"
	"reflect"
	"testing"
)

func TestRecordRoundTrip(t *testing.T) {
	payload := []byte("batch-state")
	b, err := encodeRecord(MsgPrepare, 17, payload)
	if err != nil {
		t.Fatal(err)
	}
	r, err := decodeRecord(b)
	if err != nil {
		t.Fatal(err)
	}
	if r.Type != MsgPrepare || r.TransferID != 17 || !bytes.Equal(r.Payload, payload) {
		t.Fatalf("record=%+v", r)
	}
}

func TestRecordRejectsMalformed(t *testing.T) {
	base, err := encodeRecord(MsgCommit, 1, []byte("x"))
	if err != nil {
		t.Fatal(err)
	}

	if _, err := decodeRecord(base[:controlHeader-1]); !errors.Is(err, ErrRecordShort) {
		t.Fatalf("short err=%v", err)
	}

	bad := append([]byte(nil), base...)
	bad[0] ^= 0xff
	if _, err := decodeRecord(bad); !errors.Is(err, ErrRecordMagic) {
		t.Fatalf("magic err=%v", err)
	}

	bad = append([]byte(nil), base...)
	bad[4]++
	if _, err := decodeRecord(bad); !errors.Is(err, ErrRecordVersion) {
		t.Fatalf("version err=%v", err)
	}

	bad = append([]byte(nil), base...)
	bad[5] = 0
	if _, err := decodeRecord(bad); !errors.Is(err, ErrRecordType) {
		t.Fatalf("type err=%v", err)
	}

	bad = append([]byte(nil), base...)
	binary.LittleEndian.PutUint32(bad[16:20], 2)
	if _, err := decodeRecord(bad); !errors.Is(err, ErrRecordSize) {
		t.Fatalf("size err=%v", err)
	}

	bad = append([]byte(nil), base...)
	bad[len(bad)-1] ^= 0xff
	if _, err := decodeRecord(bad); !errors.Is(err, ErrRecordCRC) {
		t.Fatalf("crc err=%v", err)
	}

	if _, err := encodeRecord(MsgPrepare, 0, make([]byte, MaxRecord+1)); !errors.Is(err, ErrRecordSize) {
		t.Fatalf("encode size err=%v", err)
	}
}

func TestPrepareRoundTrip(t *testing.T) {
	snaps := [][]byte{[]byte("one"), []byte("two-two")}
	b, err := EncodePrepare(snaps)
	if err != nil {
		t.Fatal(err)
	}
	got, err := DecodePrepare(b)
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(got, snaps) {
		t.Fatalf("got=%q", got)
	}

	empty, err := EncodePrepare(nil)
	if err != nil {
		t.Fatal(err)
	}
	got, err = DecodePrepare(empty)
	if err != nil || len(got) != 0 {
		t.Fatalf("empty got=%v err=%v", got, err)
	}
}

func TestPrepareRejectsMalformed(t *testing.T) {
	b, err := EncodePrepare([][]byte{[]byte("one"), []byte("two")})
	if err != nil {
		t.Fatal(err)
	}

	if _, err := DecodePrepare(b[:3]); !errors.Is(err, ErrRecordShort) {
		t.Fatalf("short err=%v", err)
	}

	bad := append([]byte(nil), b...)
	binary.LittleEndian.PutUint32(bad[0:4], MaxFDsPerMsg+1)
	if _, err := DecodePrepare(bad); !errors.Is(err, ErrFDCount) {
		t.Fatalf("count err=%v", err)
	}

	bad = append([]byte(nil), b...)
	binary.LittleEndian.PutUint32(bad[4:8], uint32(len(b)))
	if _, err := DecodePrepare(bad); !errors.Is(err, ErrRecordShort) {
		t.Fatalf("length err=%v", err)
	}

	bad = append(append([]byte(nil), b...), 0)
	if _, err := DecodePrepare(bad); !errors.Is(err, ErrRecordShort) {
		t.Fatalf("trailing err=%v", err)
	}
}

func TestJoinInfoRoundTrip(t *testing.T) {
	j := JoinInfo{
		Token: bytes.Repeat([]byte{7}, 32), PID: 1234,
		ProtocolVersion: 1, SnapshotVersion: 1, Build: "build",
	}
	got, err := DecodeJoin(j.Encode())
	if err != nil || !reflect.DeepEqual(j, got) {
		t.Fatalf("join=%+v err=%v", got, err)
	}

	b := j.Encode()
	if _, err := DecodeJoin(b[:1]); err == nil {
		t.Fatal("short join accepted")
	}
	bad := append([]byte(nil), b...)
	bad[0] = MaxTokenLen + 1
	if _, err := DecodeJoin(bad); err == nil {
		t.Fatal("oversized token accepted")
	}
	bad = append([]byte(nil), b...)
	binary.LittleEndian.PutUint16(bad[1+32+8:1+32+10], 1)
	if _, err := DecodeJoin(bad); err == nil {
		t.Fatal("build length mismatch accepted")
	}
}

func TestJoinAcceptRoundTrip(t *testing.T) {
	a := JoinAccept{
		ProtocolVersion: 1, SnapshotVersion: 1, Incarnation: 9, Reactors: 4,
		IntervalNanos: uint64(1e9), PayloadBytes: 128, MaxOut: 65536, OutHigh: 49152,
		Backlog: 65535, RCVBuf: 4096, SNDBuf: -2, AdminAddr: "127.0.0.1:9001",
		OwnerBuild: "owner", OwnerPID: 77,
	}
	got, err := DecodeJoinAccept(a.Encode())
	if err != nil || got != a {
		t.Fatalf("accept=%+v err=%v", got, err)
	}
	b := a.Encode()
	if _, err := DecodeJoinAccept(b[:10]); err == nil {
		t.Fatal("short accept accepted")
	}
	bad := append([]byte(nil), b...)
	binary.LittleEndian.PutUint16(bad[44:46], 255)
	if _, err := DecodeJoinAccept(bad); err == nil {
		t.Fatal("admin length mismatch accepted")
	}
}

func TestAckRoundTrip(t *testing.T) {
	b := EncodeAck(ResultBusy, "try later")
	res, detail, err := DecodeAck(b)
	if err != nil || res != ResultBusy || detail != "try later" {
		t.Fatalf("ack=%d %q err=%v", res, detail, err)
	}
	if _, _, err := DecodeAck(b[:3]); err == nil {
		t.Fatal("short ack accepted")
	}
	bad := append([]byte(nil), b...)
	binary.LittleEndian.PutUint16(bad[2:4], 1)
	if _, _, err := DecodeAck(bad); err == nil {
		t.Fatal("detail length mismatch accepted")
	}
}

func TestTokenComparison(t *testing.T) {
	a := bytes.Repeat([]byte{1}, 32)
	if !ConstantTimeTokenEqual(a, append([]byte(nil), a...)) {
		t.Fatal("equal tokens rejected")
	}
	if ConstantTimeTokenEqual(a, bytes.Repeat([]byte{2}, 32)) {
		t.Fatal("different tokens accepted")
	}
	if ConstantTimeTokenEqual(a, a[:31]) {
		t.Fatal("different length tokens accepted")
	}
}
