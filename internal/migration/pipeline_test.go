package migration

import(
 "fmt"
 "net"
 "os"
 "testing"
 "golang.org/x/sys/unix"
 "github.com/aasheesh/continuum/internal/reactor"
 "github.com/aasheesh/continuum/internal/telemetry"
)
func TestPipelinedPrepareRealSeqpacket(t *testing.T){
 for _,mode:=range []string{"ok","reject","wrong-id"}{
  t.Run(mode,func(t *testing.T){
   pair,err:=unix.Socketpair(unix.AF_UNIX,unix.SOCK_SEQPACKET|unix.SOCK_CLOEXEC,0)
   if err!=nil{t.Fatal(err)}
   wrap:=func(fd int)*Control{
    f:=os.NewFile(uintptr(fd),"seqpacket");n,err:=net.FileConn(f);f.Close()
    if err!=nil{t.Fatal(err)}
    return newControl(n.(*net.UnixConn))
   }
   old,next:=wrap(pair[0]),wrap(pair[1]);defer old.Close();defer next.Close()
   f,err:=os.Open("/dev/null");if err!=nil{t.Fatal(err)};defer f.Close()
   groups:=[]waveBatch{{id:1,prep:[]reactor.Prepared{{FD:int(f.Fd()),Snapshot:[]byte{11}}}},{id:3,prep:[]reactor.Prepared{{FD:int(f.Fd()),Snapshot:[]byte{22}}}}}
   peer:=make(chan error,1)
   go func(){
    // Both requests must arrive before any reply. A serial sender would
    // deadlock until the existing control timeout instead of passing.
    for _,g:=range groups{
     typ,id,_,fds,err:=next.Recv()
     if err!=nil{peer<-err;return}
     if typ!=MsgPrepare||id!=g.id||len(fds)!=1{CloseFDs(fds);peer<-fmt.Errorf("bad request");return}
     flags,e:=unix.FcntlInt(uintptr(fds[0]),unix.F_GETFD,0);CloseFDs(fds)
     if e!=nil||flags&unix.FD_CLOEXEC==0{peer<-fmt.Errorf("missing CLOEXEC");return}
    }
    result:=uint16(ResultOK);if mode=="reject"{result=ResultReject}
    id:=uint64(1);if mode=="wrong-id"{id=9}
    if err:=next.Send(MsgPrepared,id,EncodeAck(result,"test"),nil);err!=nil{peer<-err;return}
    peer<-next.Send(MsgPrepared,3,EncodeAck(ResultOK,""),nil)
   }()
   stats:=&telemetry.Server{}
   co:=NewCoordinator(Options{Stats:stats,PipelinePrepare:true})
   ids:=make([]uint64,2)
   sent,drained,err:=co.preparePipelined(old,groups,ids,123,"test")
   if e:=<-peer;e!=nil{t.Fatal(e)}
   if sent!=2||ids[0]!=1||ids[1]!=3{t.Fatal(sent,ids)}
   if mode=="ok"&&(!drained||err!=nil){t.Fatal(drained,err)}
   if mode=="reject"&&(!drained||err==nil){t.Fatal("rejection not safely drained",drained,err)}
   if mode=="wrong-id"&&(drained||err==nil){t.Fatal("untrusted reply marked safe",drained,err)}
   if co.SentCommit(){t.Fatal("PREPARE granted commit authority")}
  })
 }
}
