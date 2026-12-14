package main
import("testing";"github.com/aasheesh/continuum/internal/telemetry")
func TestHandoffDeltaDoesNotHideSlowUpgrade(t *testing.T){
 h:=telemetry.NewHistogram("handoff")
 for i:=0;i<100000;i++{h.Observe(1_000_000)}
 before:=h.Snapshot()
 for i:=0;i<100;i++{h.Observe(60_000_000)}
 after:=h.Snapshot()
 if after.P99Ns>=50_000_000{t.Fatal("test must demonstrate masking")}
 n,p,e:=handoffDelta(before,after)
 if e!=nil||n!=100||p!=60_000_000{t.Fatal(n,p,e)}
 if _,_,e=handoffDelta(after,before);e==nil{t.Fatal("regressed history accepted")}
}
