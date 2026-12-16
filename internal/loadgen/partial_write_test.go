package loadgen

import (
	"bytes"
	"io"
	"net"
	"testing"
	"time"

	cp "github.com/aasheesh/continuum/internal/clientproto"
	"golang.org/x/sys/unix"
)

func TestCoalescedWriteDoesNotCreditPartialData(t *testing.T) {
	listener, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	writer, err := net.DialTimeout("tcp4", listener.Addr().String(), time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer writer.Close()
	reader, err := listener.Accept()
	if err != nil {
		t.Fatal(err)
	}
	defer reader.Close()
	deadline := time.Now().Add(2 * time.Second)
	if err := writer.SetDeadline(deadline); err != nil {
		t.Fatal(err)
	}
	if err := reader.SetDeadline(deadline); err != nil {
		t.Fatal(err)
	}

	const session, seq = 7, 10
	payload := make([]byte, 128)
	cp.FillPayload(payload, session, cp.DirClientToServer, seq)
	data := cp.EncodeFrame(nil, cp.TypeData, session, seq, payload)
	ack := cp.EncodeFrame(nil, cp.TypeAck, session, seq, make([]byte, 32))
	m := newMetrics()
	now := monoNow()
	m.measurement.Store(&measurementWindow{start: now - 1, end: now + int64(2*time.Second)})
	c := &client{m: m, nextSend: seq, inflight: []ackRecord{{seq: seq, intended: now}}}
	l := &epLoop{pendingData: 1}
	e := &epClient{c: c, owner: l, dataStarted: now, pendingAck: append([]byte(nil), ack...)}
	wire := e.prepareDataWrite(data)
	if !bytes.Equal(wire, append(append([]byte(nil), ack...), data...)) || len(e.pendingAck) != 0 {
		t.Fatal("coalesced write changed frame order or retained an ACK")
	}

	offset := 0
	for _, size := range []int{len(ack), len(data) - 1, 1} {
		n, err := writer.Write(wire[offset : offset+size])
		if err != nil || n != size {
			t.Fatalf("TCP write: %d/%d: %v", n, size, err)
		}
		e.written(n)
		offset += n
		if offset != len(wire) {
			if c.sent != 0 || c.inflight[0].sent != 0 || c.nextSend != seq || l.pendingData != 1 {
				t.Fatalf("partial DATA credited at %d/%d bytes", offset, len(wire))
			}
		}
	}
	if c.sent != 1 || c.inflight[0].sent == 0 || c.nextSend != seq+1 || m.ClientSent.Load() != 1 || l.pendingData != 0 || e.dataRemaining != 0 {
		t.Fatal("full DATA not credited exactly once")
	}
	got := make([]byte, len(wire))
	if _, err := io.ReadFull(reader, got); err != nil || !bytes.Equal(got, wire) {
		t.Fatalf("TCP stream differs: %v", err)
	}
}

func TestOverdueSlotCoalescesWithoutHidingMisses(t *testing.T) {
	for _, tc := range []struct {
		name    string
		overdue time.Duration
		budget  int
		missed  int64
		sends   bool
	}{
		{"overdue", 5 * time.Millisecond, 32, 0, true},
		{"two missed slots", 2100 * time.Millisecond, 32, 2, true},
		{"future", -200 * time.Millisecond, 32, 0, false},
		{"budget exhausted", 5 * time.Millisecond, 0, 0, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			listener, err := net.Listen("tcp4", "127.0.0.1:0")
			if err != nil {
				t.Fatal(err)
			}
			defer listener.Close()
			conn, err := net.DialTimeout("tcp4", listener.Addr().String(), time.Second)
			if err != nil {
				t.Fatal(err)
			}
			defer conn.Close()
			peer, err := listener.Accept()
			if err != nil {
				t.Fatal(err)
			}
			defer peer.Close()
			if err := peer.SetReadDeadline(time.Now().Add(time.Second)); err != nil {
				t.Fatal(err)
			}
			fd, err := takeTCPFD(conn)
			if err != nil {
				t.Fatal(err)
			}
			defer unix.Close(fd)
			const session = 11
			l := &epLoop{payload: make([]byte, 128), lateCoalesceBudget: tc.budget}
			c := &client{m: newMetrics(), session: session, interval: time.Second, payload: 128}
			e := &epClient{c: c, owner: l, fd: fd, timerIndex: -1, next: monoNow() - int64(tc.overdue)}
			c.ep = e
			initial := e.next
			l.updateTimer(e)
			remote := make([]byte, 128)
			cp.FillPayload(remote, session, cp.DirServerToClient, 0)
			if err := e.consume(cp.EncodeFrame(nil, cp.TypeData, session, 0, remote)); err != nil {
				t.Fatal(err)
			}
			h, a, err := cp.ReadFrameInto(peer, make([]byte, 128))
			if err != nil || h.Type != cp.TypeAck {
				t.Fatalf("expected ACK first: %v, %v", h, err)
			}
			got, err := cp.DecodeAck(a)
			if err != nil || got.Digest != cp.DigestStep(0, 0, remote) {
				t.Fatalf("wrong ACK: %+v, %v", got, err)
			}
			if tc.sends {
				h, p, err := cp.ReadFrameInto(peer, make([]byte, 128))
				if err != nil || h.Type != cp.TypeData || !cp.CheckPayload(p, session, cp.DirClientToServer, 0) {
					t.Fatalf("bad coalesced DATA: %v, %v", h, err)
				}
				if c.sent != 1 || e.next != initial+(tc.missed+1)*int64(time.Second) || l.lateCoalesceBudget != tc.budget-1 {
					t.Fatal("timer slot or loop budget not accounted")
				}
			} else if c.sent != 0 || e.next != initial || l.lateCoalesceBudget != tc.budget {
				t.Fatal("sent DATA with no due slot or available budget")
			}
			if n := c.m.MissedSchedules.Load(); n != tc.missed {
				t.Fatalf("missed schedules: got %d, want %d", n, tc.missed)
			}
			if d, ok := l.timerDeadline(); !ok || d != e.next {
				t.Fatalf("timer lost or duplicated: %d %v", d, ok)
			}
		})
	}
}
