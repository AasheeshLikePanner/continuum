package reactor

import(
 "net"
 "io"
 "testing"
 "time"
 "golang.org/x/sys/unix"
 "github.com/aasheesh/continuum/internal/protocol"
 "github.com/aasheesh/continuum/internal/session"
 "github.com/aasheesh/continuum/internal/telemetry"
)
func TestCombineOnlyAlreadyDueDataOnRealTCP(t *testing.T){
 for _,due:=range []bool{false,true}{
  for _,bucket:=range []bool{false,true}{
   ln,err:=net.ListenTCP("tcp4",&net.TCPAddr{IP:net.IPv4(127,0,0,1)})
   if err!=nil{t.Fatal(err)}
   peer,err:=net.DialTCP("tcp4",nil,ln.Addr().(*net.TCPAddr));if err!=nil{ln.Close();t.Fatal(err)}
   conn,err:=ln.AcceptTCP();ln.Close();if err!=nil{peer.Close();t.Fatal(err)}
   f,err:=conn.File();conn.Close();if err!=nil{peer.Close();t.Fatal(err)}
   fd,err:=unix.Dup(int(f.Fd()));f.Close();if err!=nil{peer.Close();t.Fatal(err)}
   if err=unix.SetNonblock(fd,true);err!=nil{unix.Close(fd);peer.Close();t.Fatal(err)}
   r,err:=New(Config{CombineDueData:true,BucketTimers:bucket},&telemetry.Server{})
   if err!=nil{unix.Close(fd);peer.Close();t.Fatal(err)}
   if err=r.addSession(NewConn{FD:fd,SessionID:11});err!=nil{unix.Close(fd);peer.Close();r.shutdown();t.Fatal(err)}
   s:=r.sessions.at(0)
   s.State.SetFlag(session.FlagWelcomed,true)
   s.State.ExpectedIn=1
   s.State.SetFlag(session.FlagPendingAck,true)
   slot:=monoNow()+int64(time.Second)
   if due{slot=monoNow()-int64(time.Millisecond)}
   s.State.NextSendAt=slot;r.updateTimer(s)
   r.flushAck(s)
   if s.State.PendingAck(){t.Fatal("ACK deferred")}
   peer.SetReadDeadline(time.Now().Add(time.Second))
   readFrame:=func()(protocol.Header,[]byte){
    buf:=make([]byte,protocol.HeaderSize)
    if _,err:=io.ReadFull(peer,buf);err!=nil{t.Fatal(err)}
    h,err:=protocol.DecodeHeader(buf);if err!=nil{t.Fatal(err)}
    frame:=make([]byte,protocol.FrameSize(h));copy(frame,buf)
    if _,err:=io.ReadFull(peer,frame[len(buf):]);err!=nil{t.Fatal(err)}
    h,p,rest,err:=protocol.ParseFrame(frame);if err!=nil||len(rest)!=0{t.Fatal(err)}
    return h,p
   }
   h,p:=readFrame();a,e:=protocol.DecodeAck(p)
   if e!=nil||h.Type!=protocol.TypeAck||a.Sequence!=0||a.Digest!=s.State.AckDigest{t.Fatal("wrong ACK",e)}
   if due{
    h,p=readFrame()
    if h.Type!=protocol.TypeData||h.Sequence!=0||len(p)!=128{t.Fatal("wrong combined DATA")}
    if s.State.NextOut!=1||s.State.NextSendAt!=slot+int64(time.Second)||r.stats.Counters.CombinedWrites.Load()!=1{t.Fatal("slot/digest accounting changed")}
   }else{
    if s.State.NextOut!=0||s.State.NextSendAt!=slot||r.stats.Counters.CombinedWrites.Load()!=0{t.Fatal("early DATA")}
   }
   r.shutdown();peer.Close()
  }
 }
}
