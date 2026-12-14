package reactor

import(
 "testing"
 "github.com/aasheesh/continuum/internal/session"
 "github.com/aasheesh/continuum/internal/telemetry"
)

func TestPeriodicRootRescheduledExactlyOnce(t *testing.T){
 r:=&Reactor{cfg:Config{OutHigh:1,GlobalQueuedMax:1024},stats:&telemetry.Server{}}
 for i:=0;i<100;i++{
  s:=&Session{State:session.New(uint64(i+1),1000,128),timerIndex:-1}
  s.State.SetFlag(session.FlagWelcomed,true)
  s.State.NextSendAt=int64(i+1)
  s.State.Out=[]byte{1}
  r.timers.update(s)
 }
 r.runTimers(100,100)
 if len(r.timers)!=100 || r.stats.Counters.MissedSchedules.Load()!=100{t.Fatal("timer lost or duplicated")}
 for i,s:=range r.timers{
  if s.timerIndex!=i || s.State.NextSendAt!=int64(s.SessionID)+1000{t.Fatal("invalid phase or index")}
  if i>0 && r.timers[(i-1)/2].State.NextSendAt>s.State.NextSendAt{t.Fatal("heap invariant")}
 }
}
