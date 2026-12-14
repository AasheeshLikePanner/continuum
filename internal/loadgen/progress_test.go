package loadgen
import "testing"
func TestProgressDoesNotHideStarvedConnection(t *testing.T){
 closed:=make(chan struct{});close(closed)
 p:=summarizeConnections([]*client{{sent:100,expectedServer:100,migrations:3,readerDone:closed,writerDone:closed},{sent:0,expectedServer:100,migrations:2,readerDone:closed,writerDone:closed}})
 if p.Count!=2||p.MinSent!=0||p.MinReceived!=100||p.MinMigrations!=2||p.MaxMigrations!=3{t.Fatal(p)}
 p.Merge(ConnectionProgress{Count:1,MinSent:1,MinReceived:0,MinMigrations:0,MaxMigrations:0})
 if p.MinReceived!=0||p.MinMigrations!=0||p.Count!=3{t.Fatal(p)}
}
