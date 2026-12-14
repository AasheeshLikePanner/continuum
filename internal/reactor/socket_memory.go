package reactor

import(
 "context"
 "errors"
 "fmt"
 "unsafe"
 "golang.org/x/sys/unix"
)

// Linux SO_MEMINFO exposes actual allocated memory and buffer limits
// separately. The sums below are sampled bytes, not total host memory.
type SocketMemorySample struct{
 Reactor int `json:"reactor"`
 Active int `json:"active"`
 Sampled int `json:"sampled"`
 Errors int `json:"errors"`
 ReceiveAllocated uint64 `json:"receive_allocated_bytes"`
 ReceiveLimit uint64 `json:"receive_limit_bytes"`
 WriteAllocated uint64 `json:"write_allocated_bytes"`
 SendLimit uint64 `json:"send_limit_bytes"`
 ForwardAllocated uint64 `json:"forward_allocated_bytes"`
 WriteQueued uint64 `json:"write_queued_bytes"`
 MaxForwardAllocated uint32 `json:"max_forward_allocated_bytes"`
}
func socketMemory(fd int)([9]uint32,error){
 var v [9]uint32
 size:=uint32(unsafe.Sizeof(v))
 _,_,errno:=unix.Syscall6(unix.SYS_GETSOCKOPT,uintptr(fd),unix.SOL_SOCKET,unix.SO_MEMINFO,uintptr(unsafe.Pointer(&v)),uintptr(unsafe.Pointer(&size)),0)
 if errno!=0{return v,errno}
 if size!=uint32(unsafe.Sizeof(v)){return v,fmt.Errorf("unexpected SO_MEMINFO size %d",size)}
 return v,nil
}
func(r *Reactor)sampleSocketMemory(n int)SocketMemorySample{
 out:=SocketMemorySample{Reactor:r.cfg.ID,Active:r.sessions.len()}
 n=min(max(n,0),64)
 for _,s:=range r.sessions.each{
  if out.Sampled+out.Errors>=n{break}
  if s.closed||s.removed{continue}
  v,err:=socketMemory(s.fd)
  if err!=nil{out.Errors++;continue}
  out.Sampled++
  out.ReceiveAllocated+=uint64(v[0]);out.ReceiveLimit+=uint64(v[1])
  out.WriteAllocated+=uint64(v[2]);out.SendLimit+=uint64(v[3])
  out.ForwardAllocated+=uint64(v[4]);out.WriteQueued+=uint64(v[5])
  out.MaxForwardAllocated=max(out.MaxForwardAllocated,v[4])
 }
 return out
}
func(r *Reactor)SampleSocketMemory(ctx context.Context,n int)(SocketMemorySample,error){
 reply:=make(chan any,1)
 select{
 case r.cmds<-command{kind:cmdSocketMemory,n:n,reply:reply}:
 case <-ctx.Done():return SocketMemorySample{},ctx.Err()
 case <-r.done:return SocketMemorySample{},errors.New("reactor stopped")
 }
 r.wake()
 select{
 case v:=<-reply:return v.(SocketMemorySample),nil
 case <-ctx.Done():return SocketMemorySample{},ctx.Err()
 case <-r.done:return SocketMemorySample{},errors.New("reactor stopped")
 }
}
