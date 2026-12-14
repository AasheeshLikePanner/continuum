package reactor

import (
 "fmt"
 "os"
 "runtime"
 "strconv"
 "strings"

 "golang.org/x/sys/unix"
)

// Locking and pinning are distinct experiments. Goroutine exclusivity is
// already sufficient for FD ownership; OS affinity is never a correctness
// requirement. Do not modify the process-wide CPU set or grant new CPUs.
func(r *Reactor)bindThread(mode string)(func(),error){
 r.threadCPU.Store(-1)
 if mode==""||mode=="unbound"{return func(){},nil}
 if mode!="locked"&&mode!="pinned"{return nil,fmt.Errorf("invalid CONTINUUM_REACTOR_THREAD %q",mode)}
 runtime.LockOSThread()
 var old unix.CPUSet
 if err:=unix.SchedGetaffinity(0,&old);err!=nil{runtime.UnlockOSThread();return nil,err}
 if mode=="pinned"{
  cpu,err:=chooseCPU(old,r.cfg.ID)
  if err!=nil{runtime.UnlockOSThread();return nil,err}
  var one unix.CPUSet
  one.Set(cpu)
  if err=unix.SchedSetaffinity(0,&one);err!=nil{runtime.UnlockOSThread();return nil,err}
  r.threadCPU.Store(int64(cpu))
 }
 r.threadID.Store(int64(unix.Gettid()))
 return func(){
  r.threadID.Store(0)
  r.threadCPU.Store(-1)
  // Never release a modified-affinity thread to unrelated Go goroutines.
  // A goroutine exiting while locked terminates its OS thread.
  if mode=="pinned"&&unix.SchedSetaffinity(0,&old)!=nil{return}
  runtime.UnlockOSThread()
 },nil
}

func chooseCPU(mask unix.CPUSet,index int)(int,error){
 if index>=0{
  for i:=0;i<1024;i++{
   if mask.IsSet(i){
    if index==0{return i,nil}
    index--
   }
  }
 }
 return -1,fmt.Errorf("reactor index exceeds available CPUs")
}

type ThreadScheduling struct{
 ID int `json:"reactor"`
 TID int64 `json:"tid"`
 CPU int64 `json:"pinned_cpu"`
 RunningNS uint64 `json:"running_ns"`
 WaitNS uint64 `json:"run_queue_wait_ns"`
 Slices uint64 `json:"slices"`
 Available bool `json:"available"`
}
func(r *Reactor)ThreadScheduling()ThreadScheduling{
 out:=ThreadScheduling{ID:r.cfg.ID,TID:r.threadID.Load(),CPU:r.threadCPU.Load()}
 if out.TID<=0{return out}
 b,err:=os.ReadFile(fmt.Sprintf("/proc/self/task/%d/schedstat",out.TID))
 if err!=nil{return out}
 fields:=strings.Fields(string(b))
 if len(fields)<3{return out}
 a,e1:=strconv.ParseUint(fields[0],10,64)
 z,e2:=strconv.ParseUint(fields[1],10,64)
 n,e3:=strconv.ParseUint(fields[2],10,64)
 if e1!=nil||e2!=nil||e3!=nil||r.threadID.Load()!=out.TID{return out}
 out.RunningNS=a;out.WaitNS=z;out.Slices=n;out.Available=true
 return out
}
