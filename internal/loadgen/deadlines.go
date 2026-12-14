package loadgen

import "container/heap"

// The verifier keeps its independent timer implementation. Group only
// deadlines, not traffic: every connection keeps its exact intended slot.
const verifierTick int64 = 1_000_000
type verifierBucket struct{deadline int64;index int;head *epClient}
type verifierBucketHeap []*verifierBucket
func(h verifierBucketHeap)Len()int{return len(h)}
func(h verifierBucketHeap)Less(i,j int)bool{return h[i].deadline<h[j].deadline}
func(h verifierBucketHeap)Swap(i,j int){h[i],h[j]=h[j],h[i];h[i].index=i;h[j].index=j}
func(h *verifierBucketHeap)Push(x any){b:=x.(*verifierBucket);b.index=len(*h);*h=append(*h,b)}
func(h *verifierBucketHeap)Pop()any{a:=*h;n:=len(a)-1;b:=a[n];a[n]=nil;*h=a[:n];b.index=-1;return b}
type verifierBuckets struct{
 byTime map[int64]*verifierBucket
 deadlines verifierBucketHeap
 free []*verifierBucket
 count int
}
func(q *verifierBuckets)update(e *epClient){
 d:=e.next
 if rem:=d%verifierTick;rem!=0{d+=verifierTick-rem}
 if e.bucket!=nil&&e.bucket.deadline==d{return}
 q.remove(e)
 if q.byTime==nil{q.byTime=make(map[int64]*verifierBucket)}
 b:=q.byTime[d]
 if b==nil{
  if n:=len(q.free);n>0{b=q.free[n-1];q.free[n-1]=nil;q.free=q.free[:n-1]}else{b=&verifierBucket{}}
  b.deadline=d;q.byTime[d]=b;heap.Push(&q.deadlines,b)
 }
 e.bucket=b;e.prev=nil;e.nextTimer=b.head
 if b.head!=nil{b.head.prev=e}
 b.head=e;q.count++
}
func(q *verifierBuckets)remove(e *epClient){
 b:=e.bucket;if b==nil{return}
 if e.prev==nil{b.head=e.nextTimer}else{e.prev.nextTimer=e.nextTimer}
 if e.nextTimer!=nil{e.nextTimer.prev=e.prev}
 e.bucket=nil;e.prev=nil;e.nextTimer=nil;q.count--
 if b.head==nil{
  delete(q.byTime,b.deadline);heap.Remove(&q.deadlines,b.index)
  if len(q.free)<2048{q.free=append(q.free,b)}
 }
}
func(l *epLoop)updateTimer(e *epClient){
 if l.bucketTimers{l.buckets.update(e);return}
 if e.timerIndex<0{heap.Push(&l.timers,e)}else{heap.Fix(&l.timers,e.timerIndex)}
}
func(l *epLoop)removeTimer(e *epClient){
 if l.bucketTimers{l.buckets.remove(e);return}
 if e.timerIndex>=0{heap.Remove(&l.timers,e.timerIndex)}
}
func(l *epLoop)timerDeadline()(int64,bool){
 if l.bucketTimers{
  if len(l.buckets.deadlines)>0{return l.buckets.deadlines[0].deadline,true}
 }else if len(l.timers)>0{return l.timers[0].next,true}
 return 0,false
}
func(l *epLoop)dueTimer(now int64)*epClient{
 d,ok:=l.timerDeadline();if !ok||d>now{return nil}
 if l.bucketTimers{return l.buckets.deadlines[0].head}
 return l.timers[0]
}
