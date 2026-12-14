package reactor

import (
	"bytes"
	"errors"
	"io"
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
	s:=r.sessions.at(0)
	r.processReady(16)
	var events [8]unix.EpollEvent
	for i:=0;i<8;i++ {
		n,err:=unix.EpollWait(r.epfd,events[:],0)
		if err!=nil {t.Fatal(err)}
		if n==0 {break}
		for _,ev:=range events[:n] {r.dispatch(ev)}
	}
	// Deliberately make peer bytes available without dispatching EPOLLIN.
	// A write-only queue must not issue a speculative read.
	if _,err:=peer.Write([]byte("partial"));err!=nil{t.Fatal(err)}
	want:=[]byte("queued-after-writable-edge")
	if !r.appendOut(s,want) || !s.queued || s.readyRead {t.Fatal("new bytes not scheduled as write-only")}
	r.processReady(16)
	if len(s.State.Out)!=0 {t.Fatal("queued bytes not flushed")}
	if len(s.State.Partial)!=0{t.Fatal("write-only queue consumed inbound bytes")}
	deadline:=time.Now().Add(time.Second)
	for len(s.State.Partial)<7&&time.Now().Before(deadline){
		n,err:=unix.EpollWait(r.epfd,events[:],50)
		if err==unix.EINTR{continue}
		if err!=nil{t.Fatal(err)}
		for _,ev:=range events[:n]{r.dispatch(ev)}
		r.processReady(16)
	}
	if string(s.State.Partial)!="partial"{t.Fatal("read edge lost",s.State.Partial)}
	peer.SetReadDeadline(time.Now().Add(time.Second))
	got:=make([]byte,len(want))
	n,err:=io.ReadFull(peer,got)
	if err!=nil || n!=len(want) || !bytes.Equal(got,want) {t.Fatalf("read %d %q %v",n,got,err)}
	if r.stats.Counters.QueuedBytes.Load()!=0 {t.Fatal("queue accounting leak")}
}

func TestBlockedWriteResumesOnKernelEdge(t *testing.T) {
	t.Run("permanent",func(t *testing.T){testBlockedWriteResumes(t,false)})
	t.Run("demand",func(t *testing.T){testBlockedWriteResumes(t,true)})
}
func testBlockedWriteResumes(t *testing.T,dynamic bool) {
	ln,err:=net.ListenTCP("tcp4",&net.TCPAddr{IP:net.IPv4(127,0,0,1)})
	if err!=nil {t.Fatal(err)}
	defer ln.Close()
	peer,err:=net.DialTCP("tcp4",nil,ln.Addr().(*net.TCPAddr))
	if err!=nil {t.Fatal(err)}
	defer peer.Close()
	if err:=peer.SetReadBuffer(8192);err!=nil {t.Fatal(err)}
	conn,err:=ln.AcceptTCP()
	if err!=nil {t.Fatal(err)}
	f,err:=conn.File()
	conn.Close()
	if err!=nil {t.Fatal(err)}
	fd,err:=unix.Dup(int(f.Fd()))
	f.Close()
	if err!=nil {t.Fatal(err)}
	if err:=unix.SetNonblock(fd,true);err!=nil {unix.Close(fd);t.Fatal(err)}
	if err:=unix.SetsockoptInt(fd,unix.SOL_SOCKET,unix.SO_SNDBUF,8192);err!=nil {unix.Close(fd);t.Fatal(err)}
	r,err:=New(Config{DynamicWriteInterest:dynamic},&telemetry.Server{})
	if err!=nil {unix.Close(fd);t.Fatal(err)}
	defer r.shutdown()
	if err:=r.addSession(NewConn{FD:fd,SessionID:1});err!=nil {unix.Close(fd);t.Fatal(err)}
	s:=r.sessions.at(0)
	r.processReady(16)
	var events [8]unix.EpollEvent
	n,err:=unix.EpollWait(r.epfd,events[:],100)
	if err!=nil {t.Fatal(err)}
	for _,ev:=range events[:n] {r.dispatch(ev)}
	filler:=make([]byte,16384)
	total:=0
	for total<8<<20 {
		n,err:=unix.Write(fd,filler)
		if n>0 {total+=n}
		if errors.Is(err,unix.EAGAIN) {break}
		if err!=nil {t.Fatal(err)}
	}
	if total>=8<<20 {t.Fatal("did not establish backpressure")}
	// The next real frame may be partially accepted as TCP ACKs arrive.
	// Queue enough bytes to force an actual nonblocking write stall.
	want:=bytes.Repeat([]byte{0x71},32768)
	if !r.sendFrame(s,want) {t.Fatal("queue rejected")}
	if len(s.State.Out)==0 || !s.writeBlocked {t.Fatal("expected blocked pending output")}
	if dynamic && !s.writeWatched {t.Fatal("EAGAIN did not arm EPOLLOUT")}
	pending:=len(s.State.Out)
	r.writeSession(s)
	if len(s.State.Out)!=pending {t.Fatal("blocked write retried without readiness")}
	result:=make(chan error,1)
	go func(){
		peer.SetReadDeadline(time.Now().Add(4*time.Second))
		if _,err:=io.CopyN(io.Discard,peer,int64(total));err!=nil {result<-err;return}
		got:=make([]byte,len(want))
		_,err:=io.ReadFull(peer,got)
		if err==nil && !bytes.Equal(got,want) {err=errors.New("output mismatch")}
		result<-err
	}()
	deadline:=time.Now().Add(4*time.Second)
	for len(s.State.Out)>0 && time.Now().Before(deadline) {
		n,err:=unix.EpollWait(r.epfd,events[:],100)
		if err==unix.EINTR{continue}
		if err!=nil {t.Fatal(err)}
		for _,ev:=range events[:n] {r.dispatch(ev)}
		r.processReady(16)
	}
	if len(s.State.Out)!=0 {t.Fatal("output stranded")}
	if dynamic && s.writeWatched {t.Fatal("EPOLLOUT not removed after drain")}
	select {
	case err:=<-result: if err!=nil {t.Fatal(err)}
	case <-time.After(4*time.Second): t.Fatal("peer did not receive data")
	}
	if r.stats.Counters.QueuedBytes.Load()!=0 {t.Fatal("queue accounting leak")}
}
