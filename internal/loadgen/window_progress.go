package loadgen

import(
 "fmt"
 "net/http"
 "strconv"
 "time"
)

type measurementWindow struct{start,end int64}
func(w *measurementWindow)contains(t int64)bool{return t>=w.start&&t<w.end}

// Writer-owned origin/sent fields; reader-owned ACK/receive fields. The
// epoll verifier has one owner for all of them. Read only after both owners
// have stopped, as for the existing final connection progress report.
type clientWindow struct{
 origin int64
 sentSlots,sentOnTime,acked,received int64
 firstReceive,lastReceive,maxGap int64
}
func(c *client)recordWindowSend(intended,completed int64){
 w:=c.m.measurement.Load()
 if w==nil||!w.contains(intended){return}
 c.window.sentSlots++
 if w.contains(completed){c.window.sentOnTime++}
}
func(c *client)recordWindowReceive(now int64){
 w:=c.m.measurement.Load()
 if w==nil||!w.contains(now){return}
 v:=&c.window
 if v.received==0{v.firstReceive=now}else{v.maxGap=max(v.maxGap,now-v.lastReceive)}
 v.lastReceive=now;v.received++
}
func slotsInWindow(origin,interval,start,end int64)int64{
 if origin<=0||interval<=0||start>=end{return 0}
 if origin<start{
  delta:=start-origin
  origin+=((delta+interval-1)/interval)*interval
 }
 if origin>=end{return 0}
 return 1+(end-1-origin)/interval
}
type WindowProgress struct{
 Count int64 `json:"count"`
 DurationNS int64 `json:"duration_ns"`
 Invalid int64 `json:"invalid"`
 Offered int64 `json:"offered_client_slots"`
 SentSlots int64 `json:"sent_client_slots"`
 MissedSlots int64 `json:"missed_client_slots"`
 SentOnTime int64 `json:"sent_within_window"`
 Acked int64 `json:"acked_within_window"`
 Received int64 `json:"received_within_window"`
 MinOffered int64 `json:"min_offered"`
 MinSent int64 `json:"min_sent"`
 MinAcked int64 `json:"min_acked"`
 MinReceived int64 `json:"min_received"`
 MaxReceiveGapNS int64 `json:"max_receive_gap_ns"`
}
func(p *WindowProgress)Merge(q WindowProgress){
 if q.Count==0{return}
 if p.Count==0{*p=q;return}
 p.Count+=q.Count;p.Invalid+=q.Invalid
 if p.DurationNS!=q.DurationNS{p.Invalid++}
 p.Offered+=q.Offered;p.SentSlots+=q.SentSlots;p.MissedSlots+=q.MissedSlots
 p.SentOnTime+=q.SentOnTime;p.Acked+=q.Acked;p.Received+=q.Received
 p.MinOffered=min(p.MinOffered,q.MinOffered)
 p.MinSent=min(p.MinSent,q.MinSent)
 p.MinAcked=min(p.MinAcked,q.MinAcked)
 p.MinReceived=min(p.MinReceived,q.MinReceived)
 p.MaxReceiveGapNS=max(p.MaxReceiveGapNS,q.MaxReceiveGapNS)
}
func summarizeWindow(clients []*client,w *measurementWindow)WindowProgress{
 var p WindowProgress
 if w==nil{return p}
 for _,c:=range clients{
  q:=WindowProgress{Count:1,DurationNS:w.end-w.start}
  if c==nil||!progressSafe(c){q.Invalid=1;q.MaxReceiveGapNS=q.DurationNS;p.Merge(q);continue}
  v:=c.window
  q.Offered=slotsInWindow(v.origin,int64(c.interval),w.start,w.end)
  q.SentSlots=v.sentSlots;q.SentOnTime=v.sentOnTime;q.Acked=v.acked;q.Received=v.received
  q.MissedSlots=max(0,q.Offered-q.SentSlots)
  if q.Offered==0||q.SentSlots>q.Offered||q.SentOnTime>q.SentSlots||q.Acked>q.SentSlots{q.Invalid++}
  q.MinOffered=q.Offered;q.MinSent=q.SentOnTime;q.MinAcked=q.Acked;q.MinReceived=q.Received
  if v.received==0{q.MaxReceiveGapNS=q.DurationNS}else{q.MaxReceiveGapNS=max(v.maxGap,v.firstReceive-w.start,w.end-v.lastReceive)}
  p.Merge(q)
 }
 return p
}
func(d *driver)handleMeasureWindow(w http.ResponseWriter,r *http.Request){
 if r.Method!=http.MethodPost{http.Error(w,"POST required",http.StatusMethodNotAllowed);return}
 ns,err:=strconv.ParseInt(r.URL.Query().Get("duration_ns"),10,64)
 if err!=nil||ns<int64(time.Second)||ns>int64(time.Hour){http.Error(w,"invalid duration_ns",http.StatusBadRequest);return}
 start:=monoNow()
 if !d.m.measurement.CompareAndSwap(nil,&measurementWindow{start:start,end:start+ns}){http.Error(w,"measurement already configured",http.StatusConflict);return}
 w.Header().Set("Content-Type","application/json")
 _,_=fmt.Fprintf(w,"{\"duration_ns\":%d}",ns)
}
