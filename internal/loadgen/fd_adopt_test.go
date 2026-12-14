package loadgen
import("testing";"net";"golang.org/x/sys/unix";"time")
func TestDirectDescriptorAdoptionPreservesCookieAndData(t *testing.T){
 l,err:=net.Listen("tcp4","127.0.0.1:0");if err!=nil{t.Fatal(err)};defer l.Close()
 d:=net.Dialer{LocalAddr:&net.TCPAddr{IP:net.IPv4(127,0,0,2)},Control:bindAddressNoPort}
 c,err:=d.Dial("tcp4",l.Addr().String());if err!=nil{t.Fatal(err)}
 peer,err:=l.Accept();if err!=nil{c.Close();t.Fatal(err)};defer peer.Close()
 cookie,err:=socketCookie(c);if err!=nil{c.Close();t.Fatal(err)}
 fd,err:=takeTCPFD(c);if err!=nil{t.Fatal(err)};defer unix.Close(fd)
 got,err:=unix.GetsockoptUint64(fd,unix.SOL_SOCKET,57);if err!=nil||got!=cookie{t.Fatal("socket identity changed",got,cookie,err)}
 if _,err=peer.Write([]byte("original"));err!=nil{t.Fatal(err)}
 b:=make([]byte,8);end:=time.Now().Add(time.Second);off:=0
 for off<len(b)&&time.Now().Before(end){
  n,err:=unix.Read(fd,b[off:])
  if n>0{off+=n};if err==unix.EAGAIN{time.Sleep(time.Millisecond);continue};if err!=nil{t.Fatal(err)};if n==0{break}
 }
 if string(b)!="original"{t.Fatal("lost data",b)}
}
