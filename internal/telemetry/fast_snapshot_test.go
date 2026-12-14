package telemetry
import("os";"testing")
func TestOpenFDCount(t *testing.T){
 // Warm up the runtime poller before checking delta.
 f,err:=os.Open("/dev/null");if err!=nil{t.Fatal(err)};f.Close()
 before:=openFDCount()
 if before<0{t.Fatal("cannot read descriptor count")}
 var fs []*os.File
 for i:=0;i<64;i++{f,err:=os.Open("/dev/null");if err!=nil{t.Fatal(err)};fs=append(fs,f)}
 defer func(){for _,f:=range fs{f.Close()}}()
 if after:=openFDCount();after-before!=64{t.Fatalf("actual fd delta=%d want 64",after-before)}
}
func TestFastSnapshotDoesNotCallReactor(t *testing.T){
 s:=&Server{Handoff:NewHistogram("handoff"),Batch:NewHistogram("batch")}
 s.Reactors=func()[]ReactorView{t.Fatal("fast stats blocked on reactor");return nil}
 s.Counters.Active.Add(42)
 st:=s.FastSnapshot()
 if st.Counters["active"]!=42 || st.Runtime.FDs<=0{t.Fatal("lost measured counters",st)}
}
