package reactor

import(
 "testing"
 "net"
 "io"
 "time"
 "golang.org/x/sys/unix"
 "github.com/aasheesh/continuum/internal/protocol"
 "github.com/aasheesh/continuum/internal/session"
 "github.com/aasheesh/continuum/internal/telemetry"
)
func TestDrainEndWaitsForPeerFIN(t *testing.T){
 ln,err:=net.ListenTCP("tcp4",&net.TCPAddr{IP:net.IPv4(127,0,0,1)})
 if err!=nil{t.Fatal(err)};defer ln.Close()
 peer,err:=net.DialTCP("tcp4",nil,ln.Addr().(*net.TCPAddr))
 if err!=nil{t.Fatal(err)};defer peer.Close()
 conn,err:=ln.AcceptTCP();if err!=nil{t.Fatal(err)}
 f,err:=conn.File();conn.Close();if err!=nil{t.Fatal(err)}
 fd,err:=unix.Dup(int(f.Fd()));f.Close();if err!=nil{t.Fatal(err)}
 if err=unix.SetNonblock(fd,true);err!=nil{unix.Close(fd);t.Fatal(err)}
 r,err:=New(Config{DynamicWriteInterest:true},&telemetry.Server{})
 if err!=nil{unix.Close(fd);t.Fatal(err)};defer r.shutdown()
 if err=r.addSession(NewConn{FD:fd,SessionID:1});err!=nil{unix.Close(fd);t.Fatal(err)}
 s:=r.sessions.at(0);s.State.SetFlag(session.FlagWelcomed,true)
 s.State.SetFlag(session.FlagDrain,true);s.draining=true
 r.maybeFinalize(s)
 if s.closed || !s.endHalfClosed{t.Fatal("END closed connection prematurely")}
 peer.SetReadDeadline(time.Now().Add(time.Second))
 stream,err:=io.ReadAll(peer);if err!=nil{t.Fatal(err)}
 h,_,rest,err:=protocol.ParseFrame(stream)
 if err!=nil||h.Type!=protocol.TypeEnd||len(rest)!=0{t.Fatal("invalid END",err)}
 if err=peer.CloseWrite();err!=nil{t.Fatal(err)}
 var events [8]unix.EpollEvent
 until:=time.Now().Add(time.Second)
 for !s.closed&&time.Now().Before(until){
  n,err:=unix.EpollWait(r.epfd,events[:],50);if err!=nil{t.Fatal(err)}
  for _,ev:=range events[:n]{r.dispatch(ev)}
  r.processReady(16)
 }
 if !s.closed||!s.State.PeerClosed()||r.stats.Counters.CloseDrain.Load()!=1{t.Fatal("missing graceful close")}
}
