package migration
import(
 "encoding/json"
 "fmt"
 "os"
 "github.com/aasheesh/continuum/internal/telemetry"
)
// The trace is per-upgrade and owner-local. No logging, allocations or
// network calls inside an individual timed wave beyond fixed histograms.
type waveTrace struct{
 conns int
 waves int
 quiesce,prepare,activate,retire *telemetry.Histogram
}
func newWaveTrace()*waveTrace{return &waveTrace{quiesce:telemetry.NewHistogram("quiesce"),prepare:telemetry.NewHistogram("prepare"),activate:telemetry.NewHistogram("activate"),retire:telemetry.NewHistogram("retire")}}
func(t *waveTrace)observe(n int,q,p,a,r int64){
 t.conns+=n;t.waves++
 t.quiesce.Observe(q);t.prepare.Observe(p);t.activate.Observe(a);t.retire.Observe(r)
}
func(t *waveTrace)report(role string){
 b,err:=json.Marshal(map[string]any{"pid":os.Getpid(),"role":role,"connections":t.conns,"waves":t.waves,"quiesce":t.quiesce.Snapshot(),"prepare":t.prepare.Snapshot(),"activate":t.activate.Snapshot(),"retire":t.retire.Snapshot()})
 if err==nil{fmt.Fprintln(os.Stderr,"migration_wave_trace",string(b))}
}
