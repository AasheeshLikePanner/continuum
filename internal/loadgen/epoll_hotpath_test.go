package loadgen

import (
	"bytes"
	"io"
	"net"
	"testing"
	"time"

	"golang.org/x/sys/unix"
)

// Use an adopted TCP socket, not a prebuilt sockaddr: the migration check must
// still query the kernel for both endpoints and the client socket cookie.
func verifierPair(t testing.TB, network, listen string) (*epClient, net.Conn) {
	t.Helper()
	ln, err := net.Listen(network, listen)
	if err != nil {
		if network == "tcp6" {
			t.Skipf("IPv6 unavailable: %v", err)
		}
		t.Fatal(err)
	}
	defer ln.Close()
	conn, err := net.DialTimeout(network, ln.Addr().String(), time.Second)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	peer, err := ln.Accept()
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { peer.Close() })
	cookie, err := socketCookie(conn)
	if err != nil {
		t.Fatal(err)
	}
	c := &client{clientCookie: cookie, localAddr: tcpEndpoint(conn.LocalAddr()), remoteAddr: tcpEndpoint(conn.RemoteAddr())}
	fd, err := takeTCPFD(conn)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { unix.Close(fd) })
	e := &epClient{c: c, fd: fd, owner: &epLoop{}}
	c.ep = e
	return e, peer
}

func TestVerifierIdentityRejectsEitherEndpointAndCookie(t *testing.T) {
	for _, tc := range []struct{ network, listen string }{{"tcp4", "127.0.0.1:0"}, {"tcp6", "[::1]:0"}} {
		t.Run(tc.network, func(t *testing.T) {
			e, _ := verifierPair(t, tc.network, tc.listen)
			if !e.c.sameEndpoint() {
				t.Fatal("rejected original TCP connection")
			}
			c := e.c
			local, remote := c.localAddr, c.remoteAddr
			c.remoteAddr = local
			if c.sameEndpoint() {
				t.Fatal("missed peer change")
			}
			c.remoteAddr = remote
			c.localAddr = remote
			if c.sameEndpoint() {
				t.Fatal("missed local change")
			}
			c.localAddr = local
			c.clientCookie++
			if c.sameEndpoint() {
				t.Fatal("missed cookie change")
			}
		})
	}
}

func TestVerifierCoalescedQueuedTailIsPrivate(t *testing.T) {
	e, peer := verifierPair(t, "tcp4", "127.0.0.1:0")
	if err := peer.SetReadDeadline(time.Now().Add(2 * time.Second)); err != nil {
		t.Fatal(err)
	}
	l := e.owner
	// Drive the partial-write path deterministically: three bytes enter TCP,
	// and the socket must retain only its own unwritten tail across loop reuse.
	e.pendingAck = []byte("ACK A")
	wire := e.prepareDataWrite([]byte("DATA A"))
	n, err := unix.Write(e.fd, wire[:3])
	if err != nil || n != 3 {
		t.Fatalf("short TCP prefix write: %d, %v", n, err)
	}
	e.written(n)
	if err := e.appendOut(wire[n:]); err != nil {
		t.Fatal(err)
	}
	e.c.m = newMetrics()
	e.c.inflight = []ackRecord{{intended: monoNow()}}
	e.dataStarted = monoNow()
	l.pendingData = 1
	other := &epClient{owner: l, pendingAck: []byte("ACK B")}
	got := other.prepareDataWrite([]byte("DATA B"))
	if !bytes.Equal(got, []byte("ACK BDATA B")) {
		t.Fatalf("second write=%q", got)
	}
	if err := e.flush(); err != nil {
		t.Fatal(err)
	}
	want := "ACK ADATA A"
	b := make([]byte, len(want))
	if _, err := io.ReadFull(peer, b); err != nil || string(b) != want {
		t.Fatalf("queued stream=%q: %v", b, err)
	}
	if l.queued != 0 || l.pendingData != 0 || e.c.sent != 1 {
		t.Fatalf("queue=%d pending=%d sent=%d", l.queued, l.pendingData, e.c.sent)
	}
}

func BenchmarkVerifierMigrationIdentity(b *testing.B) {
	e, _ := verifierPair(b, "tcp4", "127.0.0.1:0")
	b.ReportAllocs()
	for b.Loop() {
		if !e.sameIdentity() {
			b.Fatal("identity changed")
		}
	}
}

func BenchmarkVerifierFirstCoalescedWrite(b *testing.B) {
	l := &epLoop{}
	ack := bytes.Repeat([]byte{1}, 60)
	data := bytes.Repeat([]byte{2}, 156)
	b.ReportAllocs()
	for b.Loop() {
		e := epClient{owner: l, pendingAck: ack}
		wire := e.prepareDataWrite(data)
		if len(wire) != 216 || wire[59] != 1 || wire[60] != 2 {
			b.Fatal("unexpected bytes")
		}
	}
}
