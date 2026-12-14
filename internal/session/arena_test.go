package session
import("testing";"bytes";"fmt")

func TestAppendSnapshotRetainsEarlierRecords(t *testing.T){
 var arena []byte
 var parts [][]byte
 for i:=0;i<253;i++{
  s:=New(uint64(i+1),1000000000,128)
  s.Partial=bytes.Repeat([]byte{byte(i)},i%19)
  s.Out=bytes.Repeat([]byte{byte(i+1)},i%37)
  old,err:=s.Encode(1024,1024);if err!=nil{t.Fatal(err)}
  start:=len(arena)
  arena,err=s.AppendSnapshot(arena,1024,1024);if err!=nil{t.Fatal(err)}
  part:=arena[start:len(arena):len(arena)]
  if !bytes.Equal(part,old){t.Fatal("wire format changed")}
  parts=append(parts,part)
 }
 for i,p:=range parts{
  s,err:=Decode(p,1024,1024,1)
  if err!=nil||s.SessionID!=uint64(i+1)||!bytes.Equal(s.Partial,bytes.Repeat([]byte{byte(i)},i%19))||!bytes.Equal(s.Out,bytes.Repeat([]byte{byte(i+1)},i%37)){t.Fatal("earlier snapshot corrupted",i,err)}
 }
}
var snapshotSink [][]byte
func BenchmarkSnapshotBatch(b *testing.B){
 for _,arenaMode:=range []bool{false,true}{
  b.Run(fmt.Sprint("arena=",arenaMode),func(b *testing.B){
   states:=make([]State,253)
   for i:=range states{states[i]=New(uint64(i+1),1000000000,128)}
   b.ReportAllocs();b.ResetTimer()
   for i:=0;i<b.N;i++{
    var arena []byte
    if arenaMode{arena=make([]byte,0,len(states)*FixedSize)}
    snaps:=make([][]byte,0,len(states))
    for j:=range states{
     if arenaMode{start:=len(arena);var err error;arena,err=states[j].AppendSnapshot(arena,1024,1024);if err!=nil{b.Fatal(err)};snaps=append(snaps,arena[start:len(arena):len(arena)])}else{snap,err:=states[j].Encode(1024,1024);if err!=nil{b.Fatal(err)};snaps=append(snaps,snap)}
    }
    snapshotSink=snaps
   }
  })
 }
}
