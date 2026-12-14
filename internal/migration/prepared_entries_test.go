package migration
import(
 "testing"
 "os"
 "golang.org/x/sys/unix"
 "github.com/aasheesh/continuum/internal/reactor"
)
func TestPreparedEntriesAbortClosesExactlyOwnedDescriptors(t *testing.T){
 f,err:=os.Open("/dev/null");if err!=nil{t.Fatal(err)};defer f.Close()
 d,err:=unix.FcntlInt(f.Fd(),unix.F_DUPFD_CLOEXEC,0);if err!=nil{t.Fatal(err)}
 b:=&preparedBatch{entries:[]reactor.Adopted{{FD:d}}}
 b.close()
 if len(b.entries)!=0{t.Fatal("retained owned descriptors")}
 if _,err:=unix.FcntlInt(uintptr(d),unix.F_GETFD,0);err!=unix.EBADF{t.Fatal("descriptor not closed",err)}
 b.close()
 if _,err:=unix.FcntlInt(f.Fd(),unix.F_GETFD,0);err!=nil{t.Fatal("unrelated descriptor closed",err)}
}
