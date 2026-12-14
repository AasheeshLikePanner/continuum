package reactor

import (
	"io"
	"net"
	"testing"
	"time"

	"golang.org/x/sys/unix"
	"github.com/aasheesh/continuum/internal/protocol"
	"github.com/aasheesh/continuum/internal/session"
	"github.com/aasheesh/continuum/internal/telemetry"
)

func TestShortReadFragmentAndFinalFIN(t *testing.T) {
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
	r,err:=New(Config{ShortRead:true,DeferTraffic:true},&telemetry.Server{})
	if err!=nil {unix.Close(fd);t.Fatal(err)}
	defer r.shutdown()
	if err:=r.addSession(NewConn{FD:fd,SessionID:1});err!=nil {unix.Close(fd);t.Fatal(err)}
	s:=r.sessions.at(0)
	s.State.SetFlag(session.FlagWelcomed,true)
	r.processReady(16)
	p:=make([]byte,128)
	protocol.FillPayload(p,1,protocol.DirClientToServer,0)
	frame:=protocol.AppendFrame(nil,protocol.TypeData,0,1,0,p)
	var events [8]unix.EpollEvent
	pollUntil:=func(done func()bool){
		t.Helper()
		deadline:=time.Now().Add(2*time.Second)
		for !done() && time.Now().Before(deadline){
			n,err:=unix.EpollWait(r.epfd,events[:],50)
			if err!=nil {t.Fatal(err)}
			for _,ev:=range events[:n]{r.dispatch(ev)}
			r.processReady(16)
		}
		if !done(){t.Fatal("readiness or EOF stranded")}
	}
	if _,err:=peer.Write(frame[:7]);err!=nil{t.Fatal(err)}
	pollUntil(func()bool{return len(s.State.Partial)==7})
	if _,err:=peer.Write(frame[7:]);err!=nil{t.Fatal(err)}
	pollUntil(func()bool{return s.State.ExpectedIn==1})
	protocol.FillPayload(p,1,protocol.DirClientToServer,1)
	frame=protocol.AppendFrame(frame[:0],protocol.TypeData,0,1,1,p)
	if _,err:=peer.Write(frame);err!=nil{t.Fatal(err)}
	if err:=peer.CloseWrite();err!=nil{t.Fatal(err)}
	pollUntil(func()bool{return s.closed})
	if s.State.ExpectedIn!=2 || !s.State.PeerClosed(){t.Fatal("lost final frame or FIN")}
	peer.SetReadDeadline(time.Now().Add(time.Second))
	data,err:=io.ReadAll(peer)
	if err!=nil {t.Fatal(err)}
	count:=0
	for len(data)>0{
		h,_,rest,err:=protocol.ParseFrame(data)
		if err!=nil || h.Type!=protocol.TypeAck {t.Fatal("invalid ACK stream",err)}
		count++;data=rest
	}
	if count!=2 {t.Fatalf("expected two ACKs, got %d",count)}
}
