package migration

import("bytes";"testing")
func TestReusableRecordWireCompatibility(t *testing.T){
 buf:=bytes.Repeat([]byte{0xff},controlHeader+4096)
 for _,n:=range []int{4096,0,1,128,1024,0}{
  payload:=bytes.Repeat([]byte{byte(n)},n)
  want,err:=encodeRecord(MsgPrepare,23,payload)
  if err!=nil{t.Fatal(err)}
  got,err:=encodeRecordInto(buf[:0],MsgPrepare,23,payload)
  if err!=nil || !bytes.Equal(got,want){t.Fatal("wire mismatch",n,err)}
  if _,err:=decodeRecord(got);err!=nil{t.Fatal(err)}
  buf=got[:0]
 }
}
var recordSink []byte
func BenchmarkReusableControlRecord(b *testing.B){
 payload:=make([]byte,253*124)
 for _,reuse:=range []bool{false,true}{
  name:="allocate";if reuse{name="reuse"}
  b.Run(name,func(b *testing.B){
   var dst []byte
   b.ReportAllocs()
   for i:=0;i<b.N;i++{
    if !reuse{dst=nil}
    dst,_=encodeRecordInto(dst[:0],MsgPrepare,uint64(i),payload)
   }
   recordSink=dst
  })
 }
}
