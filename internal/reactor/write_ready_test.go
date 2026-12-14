package reactor

import (
	"bytes"
	"net"
	"testing"
	"time"

	"golang.org/x/sys/unix"
	"github.com/aasheesh/continuum/internal/telemetry"
)

func TestQueuedWriteAfterInitialWritableEdge(t *testing.T) {
	ln,err:=net.ListenTCP("tcp4",&net.TCPAddr{IP:net.IPv4(127,0,0,1)})
	if err!=nil {t.Fatal(err)}
	defer ln.Close()
	peer,err:=net.DialTCP("tcp4",nil,ln.Addr().(*net.TCPAddr))
	if err!=nil {t.Fatal(err)}
	defer peer.Close()
	conn,err:=ln.AcceptTCP()
	if err!=nil {t.Fatal(err)}
	f,err:=conn.File()
	conn.Close()
	if err!=nil {t.Fatal(err)}
	fd,err:=unix.Dup(int(f.Fd()))
	f.Close()
	if err!=nil {t.Fatal(err)}
	if err:=unix.SetNonblock(fd,true);err!=nil {unix.Close(fd);t.Fatal(err)}
	r,err:=New(Config{},&telemetry.Server{})
	if err!=nil {unix.Close(fd);t.Fatal(err)}
	defer r.shutdown()
	if err:=r.addSession(NewConn{FD:fd,SessionID:1});err!=nil {unix.Close(fd);t.Fatal(err)}
	s:=r.sessions[0]
	r.processReady(16)
	var events [8]unix.EpollEvent
	for i:=0;i<8;i++ {
		n,err:=unix.EpollWait(r.epfd,events[:],0)
		if err!=nil {t.Fatal(err)}
		if n==0 {break}
		for _,ev:=range events[:n] {r.dispatch(ev)}
	}
	want:=[]byte("queued-after-writable-edge")
	if !r.appendOut(s,want) || !s.queued {t.Fatal("new bytes not scheduled")}
	r.processReady(16)
	if len(s.State.Out)!=0 {t.Fatal("queued bytes not flushed")}
	peer.SetReadDeadline(time.Now().Add(time.Second))
	got:=make([]byte,len(want))
	n,err:=peer.Read(got)
	if err!=nil || n!=len(want) || !bytes.Equal(got,want) {t.Fatalf("read %d %q %v",n,got,err)}
	if r.stats.Counters.QueuedBytes.Load()!=0 {t.Fatal("queue accounting leak")}
}
