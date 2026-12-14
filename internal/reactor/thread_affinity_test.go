package reactor

import("testing";"runtime";"golang.org/x/sys/unix")
func TestChooseCPUSparseMask(t *testing.T){
 var mask unix.CPUSet;mask.Set(3);mask.Set(9)
 for i,want:=range []int{3,9}{if got,err:=chooseCPU(mask,i);err!=nil||got!=want{t.Fatal(got,err)}}
 if _,err:=chooseCPU(mask,2);err==nil{t.Fatal("oversubscribed pin plan")}
}
func TestPinnedThreadRestoresAffinity(t *testing.T){
 runtime.LockOSThread()
 defer runtime.UnlockOSThread()
 var before,after unix.CPUSet
 if err:=unix.SchedGetaffinity(0,&before);err!=nil{t.Fatal(err)}
 r:=&Reactor{}
 release,err:=r.bindThread("pinned");if err!=nil{t.Fatal(err)}
 defer release()
 if err=unix.SchedGetaffinity(0,&after);err!=nil{t.Fatal(err)}
 if after.Count()!=1||!after.IsSet(int(r.threadCPU.Load())){t.Fatal("pin was not applied")}
 if r.threadID.Load()!=int64(unix.Gettid()){t.Fatal("incorrect thread identity")}
 if !r.ThreadScheduling().Available{t.Fatal("missing kernel scheduler counters")}
}
