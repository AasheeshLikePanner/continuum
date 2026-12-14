package reactor

import(
 "math/rand"
 "testing"
 "fmt"
 "github.com/aasheesh/continuum/internal/session"
 "github.com/aasheesh/continuum/internal/telemetry"
)

func TestBucketTimersRandomUpdateRemoveAndExpire(t *testing.T){
 rng:=rand.New(rand.NewSource(71))
 var q bucketTimers
 sessions:=make([]Session,2000)
 active:=make(map[*Session]int64)
 for i:=0;i<40000;i++{
  s:=&sessions[rng.Intn(len(sessions))]
  if rng.Intn(4)==0{q.remove(s);delete(active,s)}else{
   s.State.NextSendAt=1+int64(rng.Intn(5_000_000_000))
   q.update(s);active[s]=s.State.NextSendAt
  }
  if q.count!=len(active){t.Fatal("count mismatch")}
 }
 now:=int64(0)
 for len(active)>0{
  if len(q.heap)==0{t.Fatal("lost timers")}
  now=q.heap[0].deadline
  for s:=q.due(now);s!=nil;s=q.due(now){
   d,ok:=active[s]
   if !ok||d>now||now-d>=timerQuantum{t.Fatal("early, late, or duplicate expiry",d,now)}
   delete(active,s);q.remove(s)
  }
 }
 if q.count!=0||len(q.heap)!=0||len(q.byDeadline)!=0{t.Fatal("retained stale timers")}
}
func TestBucketPeriodicMissesAndMigrationRestore(t *testing.T){
 old:=&Reactor{cfg:Config{BucketTimers:true,OutHigh:1,GlobalQueuedMax:1024},stats:&telemetry.Server{}}
 next:=&Reactor{cfg:old.cfg,stats:&telemetry.Server{}}
 s:=&Session{State:session.New(1,1_000_000_000,128),timerIndex:-1}
 s.State.SetFlag(session.FlagWelcomed,true);s.State.NextSendAt=123;s.State.Out=[]byte{1}
 old.updateTimer(s)
 if old.dueTimer(999999)!=nil{t.Fatal("early fire")}
 old.runTimers(2_001_000_000,1)
 if s.State.NextSendAt!=3_000_000_123||old.stats.Counters.MissedSchedules.Load()!=3{t.Fatal("phase/missed slots changed")}
 old.removeTimer(s)
 next.updateTimer(s)
 if old.timerCount()!=0||next.timerCount()!=1||next.dueTimer(3_000_000_123)!=nil||next.dueTimer(3_001_000_000)!=s{t.Fatal("migration changed timer")}
}
func BenchmarkPeriodicScheduler(b *testing.B){
 for _,n:=range []int{10000,100000,1000000}{
  for _,bucket:=range []bool{false,true}{
   b.Run(fmt.Sprintf("%d/buckets=%t",n,bucket),func(b *testing.B){
    r:=&Reactor{cfg:Config{BucketTimers:bucket}}
    ss:=make([]Session,n)
    rng:=rand.New(rand.NewSource(42))
    for i:=range ss{ss[i].timerIndex=-1;ss[i].State.NextSendAt=1+int64(rng.Intn(1_000_000_000));r.updateTimer(&ss[i])}
    b.ReportAllocs();b.ResetTimer()
    for i:=0;i<b.N;i++{
     d,_:=r.timerDeadline();s:=r.dueTimer(d);s.State.NextSendAt+=1_000_000_000;r.updateTimer(s)
    }
   })
  }
 }
}
