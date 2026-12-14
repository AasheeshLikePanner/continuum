package migration

import("reflect";"testing")
func TestWaveCodec(t *testing.T){
	ids:=[]uint64{1,3,5,7}
	got,err:=decodeWave(encodeWave(ids))
	if err!=nil || !reflect.DeepEqual(got,ids){t.Fatal(got,err)}
	for _,bad:=range [][]byte{nil,{1},encodeWave([]uint64{1,1}),encodeWave([]uint64{0}),make([]byte,72)}{
		if _,err:=decodeWave(bad);err==nil{t.Fatal("accepted invalid wave")}
	}
}
