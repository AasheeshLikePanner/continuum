package main
import(
 "fmt"
 "github.com/aasheesh/continuum/internal/telemetry"
)
// The cumulative distribution cannot hide a bad later upgrade. Subtract
// the exact bucket counts, not the cumulative percentile values. Reject
// inconsistent layouts/counts instead of reporting a guessed percentile.
func handoffDelta(before,after telemetry.HistogramView)(int64,int64,error){
 n:=after.Count-before.Count
 if before.Count<0||n<=0||len(after.Buckets)==0{return 0,0,fmt.Errorf("missing new handoff observations")}
 if before.Count!=0&&len(before.Buckets)!=len(after.Buckets){return 0,0,fmt.Errorf("incompatible histogram layout")}
 if len(before.Buckets)!=0&&len(before.Buckets)!=len(after.Buckets){return 0,0,fmt.Errorf("incompatible prior buckets")}
 target:=n-n/100
 var sum,p99 int64
 for i,b:=range after.Buckets{
  if b.UpperNs<=0||(i>0&&after.Buckets[i-1].UpperNs>=b.UpperNs){return 0,0,fmt.Errorf("invalid bucket order")}
  old:=int64(0)
  if len(before.Buckets)>0{
   if before.Buckets[i].UpperNs!=b.UpperNs||before.Buckets[i].Count<0{return 0,0,fmt.Errorf("invalid prior bucket")}
   old=before.Buckets[i].Count
  }
  if b.Count<old{return 0,0,fmt.Errorf("bucket count regressed")}
  sum+=b.Count-old
  if p99==0&&sum>=target{p99=b.UpperNs}
 }
 if sum!=n||p99==0{return 0,0,fmt.Errorf("bucket count mismatch")}
 return n,p99,nil
}
