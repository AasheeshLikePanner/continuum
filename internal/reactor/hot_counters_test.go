package reactor
import("testing";"github.com/aasheesh/continuum/internal/telemetry")
func TestHotCountersExactAndIdempotentFlush(t *testing.T){
 for _,batch:=range []bool{false,true}{
  r:=&Reactor{cfg:Config{BatchHotCounters:batch},stats:&telemetry.Server{}}
  for i:=0;i<1000;i++{
   r.addBytesIn(int64(i+1))
   r.addBytesOut(int64(i+1))
   r.addClientFrames(int64(i+1))
   r.addServerFrames(int64(i+1))
   r.addAcksSent(int64(i+1))
   r.addAcksReceived(int64(i+1))
   r.addMissedSchedules(int64(i+1))
  }
  r.flushHot();r.flushHot()
  if got:=r.stats.Counters.BytesIn.Load();got!=500500{t.Fatalf("BytesIn=%d",got)}
  if got:=r.stats.Counters.BytesOut.Load();got!=500500{t.Fatalf("BytesOut=%d",got)}
  if got:=r.stats.Counters.ClientFrames.Load();got!=500500{t.Fatalf("ClientFrames=%d",got)}
  if got:=r.stats.Counters.ServerFrames.Load();got!=500500{t.Fatalf("ServerFrames=%d",got)}
  if got:=r.stats.Counters.AcksSent.Load();got!=500500{t.Fatalf("AcksSent=%d",got)}
  if got:=r.stats.Counters.AcksReceived.Load();got!=500500{t.Fatalf("AcksReceived=%d",got)}
  if got:=r.stats.Counters.MissedSchedules.Load();got!=500500{t.Fatalf("MissedSchedules=%d",got)}
 }
}
