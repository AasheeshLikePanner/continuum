package loadgen

import("testing";"net/http";"net/http/httptest";"time")

func TestWindowSlotBoundaries(t *testing.T){
 for _,c:=range []struct{o,i,s,e,n int64}{{1,10,1,31,3},{1,10,2,31,2},{1,10,2,32,3},{31,10,1,31,0},{0,10,1,31,0}}{
  if got:=slotsInWindow(c.o,c.i,c.s,c.e);got!=c.n{t.Fatal(c,got)}
 }
}
func TestWindowCannotCountWarmupOrLateDelivery(t *testing.T){
 m:=newMetrics()
 w:=&measurementWindow{start:100,end:130};m.measurement.Store(w)
 c:=&client{m:m,interval:10*time.Nanosecond,ep:&epClient{fd:-1}}
 c.window.origin=1
 c.recordWindowSend(91,101) // intended in warmup
 c.recordWindowSend(101,102)
 c.recordWindowSend(111,131) // completed after measurement
 c.recordWindowSend(131,132)
 c.recordWindowReceive(99);c.recordWindowReceive(102);c.recordWindowReceive(123);c.recordWindowReceive(130)
 c.window.acked=1
 p:=summarizeWindow([]*client{c},w)
 if p.Count!=1||p.Offered!=3||p.SentSlots!=2||p.MissedSlots!=1||p.MinSent!=1||p.MinAcked!=1||p.MinReceived!=2||p.MaxReceiveGapNS!=21||p.Invalid!=0{t.Fatal(p)}
 p.Merge(WindowProgress{Count:1,DurationNS:30})
 if p.Count!=2||p.MinReceived!=0||p.MinSent!=0{t.Fatal("hidden inactive connection",p)}
}
func TestMeasurementCannotBeReset(t *testing.T){
 d:=&driver{m:newMetrics()}
 for _,want:=range []int{http.StatusOK,http.StatusConflict}{
  r:=httptest.NewRequest(http.MethodPost,"/measure-window?duration_ns=300000000000",nil)
  w:=httptest.NewRecorder();d.handleMeasureWindow(w,r)
  if w.Code!=want{t.Fatal(w.Code,w.Body.String())}
 }
}
