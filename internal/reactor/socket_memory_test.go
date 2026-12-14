package reactor
import("testing";"net";"golang.org/x/sys/unix")
func TestSocketMemoryReadsActualTCP(t *testing.T){
 l,err:=net.Listen("tcp4","127.0.0.1:0");if err!=nil{t.Fatal(err)};defer l.Close()
 c,err:=net.Dial("tcp4",l.Addr().String());if err!=nil{t.Fatal(err)};defer c.Close()
 s,err:=l.Accept();if err!=nil{t.Fatal(err)};defer s.Close()
 raw,err:=s.(*net.TCPConn).SyscallConn();if err!=nil{t.Fatal(err)}
 var v [9]uint32
 var se error
 if err=raw.Control(func(fd uintptr){v,se=socketMemory(int(fd))});err!=nil{t.Fatal(err)}
 if se!=nil{t.Fatal(se)}
 if v[1]==0||v[3]==0{t.Fatal("missing receive/send limits",v)}
 if _,err:=socketMemory(-1);err!=unix.EBADF{t.Fatal("invalid descriptor unexpectedly accepted",err)}
}
