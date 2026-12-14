package clientproto
import("bytes";"errors";"testing")
func TestStreamParserMatchesIndependentReader(t *testing.T){
	for _,size:=range []int{0,1,128,MaxPayload}{
		p:=bytes.Repeat([]byte{37},size)
		frame:=EncodeFrame(nil,TypeData,123,45,p)
		want,wp,err:=ReadFrame(bytes.NewReader(frame))
		if err!=nil{t.Fatal(err)}
		for i:=0;i<len(frame);i++{
			_,_,_,err:=ParseStreamFrame(frame[:i])
			if !errors.Is(err,ErrShort){t.Fatal(i,err)}
		}
		got,gp,rest,err:=ParseStreamFrame(append(append([]byte(nil),frame...),frame...))
		if err!=nil || got!=want || !bytes.Equal(gp,wp) || !bytes.Equal(rest,frame){t.Fatal("frame mismatch")}
		if size>0{frame[len(frame)-1]^=1;if _,_,_,err:=ParseStreamFrame(frame);!errors.Is(err,ErrChecksum){t.Fatal("checksum not verified")}}
	}
}
