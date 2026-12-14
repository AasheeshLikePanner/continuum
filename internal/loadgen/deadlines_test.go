package loadgen

import("testing";"math/rand";"fmt")
func TestVerifierDeadlineQueues(t *testing.T){
 for _,mode:=range []bool{false,true}{
  l:=&epLoop{bucketTimers:mode}
  rng:=rand.New(rand.NewSource(417))
  es:=make([]epClient,3000);active:=map[*epClient]int64{}
  for i:=range es{es[i].timerIndex=-1}
  for i:=0;i<60000;i++{
   e:=&es[rng.Intn(len(es))]
   if rng.Intn(4)==0{l.removeTimer(e);delete(active,e)}else{e.next=1+rng.Int63n(3_000_000_000);l.updateTimer(e);active[e]=e.next}
  }
  for len(active)>0{
   d,ok:=l.timerDeadline();if !ok{t.Fatal("lost timers")}
   e:=l.dueTimer(d);if e==nil{t.Fatal("missing due timer")}
   want,ok:=active[e]
   if !ok||want>d||d-want>=verifierTick{t.Fatal("early, duplicate or rounded too far",mode,d,want)}
   if !mode&&want!=d{t.Fatal("heap deadline changed")}
   l.removeTimer(e);delete(active,e)
  }
  if _,ok:=l.timerDeadline();ok{t.Fatal("stale timer")}
 }
}
func BenchmarkVerifierTimers(b *testing.B){
 for _,n:=range []int{50000,100000,1000000}{
  for _,mode:=range []bool{false,true}{
   b.Run(fmt.Sprintf("%d/buckets=%t",n,mode),func(b *testing.B){
    l:=&epLoop{bucketTimers:mode};es:=make([]epClient,n);rng:=rand.New(rand.NewSource(27))
    for i:=range es{es[i].timerIndex=-1;es[i].next=1+rng.Int63n(1_000_000_000);l.updateTimer(&es[i])}
    b.ReportAllocs();b.ResetTimer()
    for i:=0;i<b.N;i++{d,_:=l.timerDeadline();e:=l.dueTimer(d);e.next+=1_000_000_000;l.updateTimer(e)}
   })
  }
 }
}
