package reactor

import("testing";"math/rand";"fmt")
func TestSessionTableSlotReuseAndRemovalDuringIteration(t *testing.T){
 for _,indexed:=range []bool{false,true}{
  table:=sessionTable{indexed:indexed}
  old:=&Session{token:makeToken(tokenKindSession,7,1)}
  table.put(7,old)
  table.remove(7)
  next:=&Session{token:makeToken(tokenKindSession,7,2)}
  table.put(7,next)
  if got,ok:=table.get(7);!ok||got!=next||got.token==old.token{t.Fatal("stale registration",indexed)}
  rng:=rand.New(rand.NewSource(43))
  expected:=map[uint32]*Session{7:next}
  for i:=0;i<30000;i++{
   slot:=uint32(rng.Intn(10000))
   if rng.Intn(3)==0{table.remove(slot);delete(expected,slot)}else{
    s:=&Session{};table.put(slot,s);expected[slot]=s
   }
   if table.len()!=len(expected){t.Fatal("count mismatch",indexed)}
  }
  seen:=map[uint32]bool{}
  for slot,s:=range table.each{
   if seen[slot]||expected[slot]!=s{t.Fatal("missing or duplicate session",indexed,slot)}
   seen[slot]=true
   if slot%3!=0{table.remove(slot);delete(expected,slot)}
  }
  if table.len()!=len(expected){t.Fatal("iteration removal lost live session")}
  for slot,s:=range expected{if table.at(slot)!=s{t.Fatal("wrong live pointer")}}
  for slot:=range table.each{table.remove(slot)}
  if table.len()!=0{t.Fatal("not empty")}
 }
}
var lookupSink *Session
func BenchmarkSessionLookup(b *testing.B){
 for _,n:=range []int{10000,100000,1000000}{
  for _,indexed:=range []bool{false,true}{
   b.Run(fmt.Sprintf("%d/indexed=%t",n,indexed),func(b *testing.B){
    table:=sessionTable{indexed:indexed};ss:=make([]Session,n)
    rng:=rand.New(rand.NewSource(73))
    keys:=make([]uint32,65536)
    for i:=range ss{ss[i].token=makeToken(tokenKindSession,uint32(i),uint64(i+1));table.put(uint32(i),&ss[i])}
    for i:=range keys{keys[i]=uint32(rng.Intn(n))}
    b.ReportAllocs();b.ResetTimer()
    for i:=0;i<b.N;i++{lookupSink,_=table.get(keys[i&65535])}
   })
  }
 }
}
func BenchmarkSessionTableBuild(b *testing.B){
 for _,indexed:=range []bool{false,true}{
  b.Run(fmt.Sprintf("100K/indexed=%t",indexed),func(b *testing.B){
   ss:=make([]Session,100000)
   b.ReportAllocs();b.ResetTimer()
   for i:=0;i<b.N;i++{table:=sessionTable{indexed:indexed};for j:=range ss{table.put(uint32(j),&ss[j])};if table.len()!=len(ss){b.Fatal("count")}}
  })
 }
}
