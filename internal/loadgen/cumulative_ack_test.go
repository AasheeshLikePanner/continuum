package loadgen

import(
 "testing"
 cp "github.com/aasheesh/continuum/internal/clientproto"
)
func TestCumulativeAckMeasuresEveryFrameAndReusesCapacity(t *testing.T){
 m:=newMetrics()
 c:=&client{m:m,session:9,inflight:make([]ackRecord,3,8)}
 c.inflight[0]=ackRecord{seq:0,digest:12,intended:1000,sent:2000}
 c.inflight[1]=ackRecord{seq:1,digest:34,intended:3000,sent:4000}
 c.inflight[2]=ackRecord{seq:2,digest:56,intended:5000,sent:6000}
 payload:=make([]byte,32)
 // ACK wire fields are sequence, cumulative digest, receive and send clocks.
 payload[0]=2
 payload[8]=56
 if !c.handleFrame(cp.Header{Type:cp.TypeAck,SessionID:9},payload,10000){t.Fatal("ACK rejected")}
 if m.ClientFramesAcked.Load()!=3 || m.AckLatency.Snapshot().Count!=3 || m.AckLatency.Snapshot().MaxNs!=9000 {t.Fatal("cumulative frame latency lost")}
 if len(c.inflight)!=0 || cap(c.inflight)!=8 {t.Fatal("ACK storage not reused")}
}
