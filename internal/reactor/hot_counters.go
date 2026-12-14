package reactor

// Hot counters are statistics only. Active ownership, queued bytes, and
// error counters remain immediate. Publish before waiting or processing
// control commands, and before the reactor exits. No observations sampled.
type hotCounters struct {
 BytesIn int64
 BytesOut int64
 ClientFrames int64
 ServerFrames int64
 AcksSent int64
 AcksReceived int64
 MissedSchedules int64
}
func(r *Reactor)addBytesIn(v int64){
 if r.cfg.BatchHotCounters{r.hot.BytesIn+=v;return}
 r.stats.Counters.BytesIn.Add(v)
}
func(r *Reactor)addBytesOut(v int64){
 if r.cfg.BatchHotCounters{r.hot.BytesOut+=v;return}
 r.stats.Counters.BytesOut.Add(v)
}
func(r *Reactor)addClientFrames(v int64){
 if r.cfg.BatchHotCounters{r.hot.ClientFrames+=v;return}
 r.stats.Counters.ClientFrames.Add(v)
}
func(r *Reactor)addServerFrames(v int64){
 if r.cfg.BatchHotCounters{r.hot.ServerFrames+=v;return}
 r.stats.Counters.ServerFrames.Add(v)
}
func(r *Reactor)addAcksSent(v int64){
 if r.cfg.BatchHotCounters{r.hot.AcksSent+=v;return}
 r.stats.Counters.AcksSent.Add(v)
}
func(r *Reactor)addAcksReceived(v int64){
 if r.cfg.BatchHotCounters{r.hot.AcksReceived+=v;return}
 r.stats.Counters.AcksReceived.Add(v)
}
func(r *Reactor)addMissedSchedules(v int64){
 if r.cfg.BatchHotCounters{r.hot.MissedSchedules+=v;return}
 r.stats.Counters.MissedSchedules.Add(v)
}
func(r *Reactor)flushHot(){
 if !r.cfg.BatchHotCounters{return}
 if v:=r.hot.BytesIn;v!=0{r.stats.Counters.BytesIn.Add(v);r.hot.BytesIn=0}
 if v:=r.hot.BytesOut;v!=0{r.stats.Counters.BytesOut.Add(v);r.hot.BytesOut=0}
 if v:=r.hot.ClientFrames;v!=0{r.stats.Counters.ClientFrames.Add(v);r.hot.ClientFrames=0}
 if v:=r.hot.ServerFrames;v!=0{r.stats.Counters.ServerFrames.Add(v);r.hot.ServerFrames=0}
 if v:=r.hot.AcksSent;v!=0{r.stats.Counters.AcksSent.Add(v);r.hot.AcksSent=0}
 if v:=r.hot.AcksReceived;v!=0{r.stats.Counters.AcksReceived.Add(v);r.hot.AcksReceived=0}
 if v:=r.hot.MissedSchedules;v!=0{r.stats.Counters.MissedSchedules.Add(v);r.hot.MissedSchedules=0}
}
