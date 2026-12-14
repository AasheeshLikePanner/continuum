package reactor

import "container/heap"

// Group exact deadlines by their ceiling millisecond. The original
// NextSendAt is never rounded or changed by the queue. A bucket becomes
// eligible at its upper bound, so no send occurs early and intentional
// scheduling granularity is less than 1ms. The heap indexes occupied
// buckets, not connections. No empty-tick scanning or stale entries.
const timerQuantum int64 = 1_000_000

type deadlineBucket struct {
 deadline int64
 index int
 head *Session
}
type bucketHeap []*deadlineBucket
func(h bucketHeap)Len()int{return len(h)}
func(h bucketHeap)Less(i,j int)bool{return h[i].deadline<h[j].deadline}
func(h bucketHeap)Swap(i,j int){h[i],h[j]=h[j],h[i];h[i].index=i;h[j].index=j}
func(h *bucketHeap)Push(x any){b:=x.(*deadlineBucket);b.index=len(*h);*h=append(*h,b)}
func(h *bucketHeap)Pop()any{a:=*h;n:=len(a)-1;b:=a[n];a[n]=nil;*h=a[:n];b.index=-1;return b}

type bucketTimers struct {
 byDeadline map[int64]*deadlineBucket
 heap bucketHeap
 free []*deadlineBucket
 count int
}

func ceilDeadline(ns int64)int64{
 rem:=ns%timerQuantum
 if rem==0{return ns}
 return ns+timerQuantum-rem
}
func(q *bucketTimers)update(s *Session){
 d:=ceilDeadline(s.State.NextSendAt)
 if b:=s.timerBucket;b!=nil&&b.deadline==d{return}
 q.remove(s)
 if q.byDeadline==nil{q.byDeadline=make(map[int64]*deadlineBucket)}
 b:=q.byDeadline[d]
 if b==nil{
  if n:=len(q.free);n>0{b=q.free[n-1];q.free[n-1]=nil;q.free=q.free[:n-1]}else{b=&deadlineBucket{}}
  b.deadline=d
  q.byDeadline[d]=b
  heap.Push(&q.heap,b)
 }
 s.timerBucket=b
 s.timerPrev=nil
 s.timerNext=b.head
 if b.head!=nil{b.head.timerPrev=s}
 b.head=s
 q.count++
}
func(q *bucketTimers)remove(s *Session){
 b:=s.timerBucket
 if b==nil{return}
 if s.timerPrev==nil{b.head=s.timerNext}else{s.timerPrev.timerNext=s.timerNext}
 if s.timerNext!=nil{s.timerNext.timerPrev=s.timerPrev}
 s.timerBucket=nil;s.timerPrev=nil;s.timerNext=nil
 q.count--
 if b.head==nil{
  delete(q.byDeadline,b.deadline)
  heap.Remove(&q.heap,b.index)
  if len(q.free)<2048{q.free=append(q.free,b)}
 }
}
func(q *bucketTimers)due(now int64)*Session{
 if len(q.heap)==0||q.heap[0].deadline>now{return nil}
 return q.heap[0].head
}
func(r *Reactor)updateTimer(s *Session){if r.cfg.BucketTimers{r.buckets.update(s)}else{r.timers.update(s)}}
func(r *Reactor)removeTimer(s *Session){if r.cfg.BucketTimers{r.buckets.remove(s)}else{r.timers.remove(s)}}
func(r *Reactor)timerCount()int{if r.cfg.BucketTimers{return r.buckets.count};return len(r.timers)}
func(r *Reactor)timerDeadline()(int64,bool){
 if r.cfg.BucketTimers{if len(r.buckets.heap)>0{return r.buckets.heap[0].deadline,true};return 0,false}
 if len(r.timers)>0{return r.timers[0].State.NextSendAt,true}
 return 0,false
}
func(r *Reactor)dueTimer(now int64)*Session{
 if r.cfg.BucketTimers{return r.buckets.due(now)}
 if len(r.timers)>0&&r.timers[0].State.NextSendAt<=now{return r.timers[0]}
 return nil
}
