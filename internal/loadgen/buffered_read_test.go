package loadgen

import (
	"bufio"
	"bytes"
	"io"
	"testing"

	cp "github.com/aasheesh/continuum/internal/clientproto"
)

type countingInput struct { r io.Reader; calls int }
func (c *countingInput) Read(b []byte)(int,error){ c.calls++;return c.r.Read(b) }

func TestBufferedIndependentVerifier(t *testing.T) {
	var stream []byte
	for i:=uint64(0);i<1000;i++ {
		stream=cp.EncodeFrame(stream,cp.TypeData,7,i,bytes.Repeat([]byte{byte(i)},128))
	}
	for _,buffered:=range []bool{false,true} {
		c:=&countingInput{r:bytes.NewReader(stream)}
		var reader io.Reader=c
		if buffered {reader=bufio.NewReaderSize(c,512)}
		buf:=make([]byte,256)
		for i:=uint64(0);i<1000;i++ {
			h,p,err:=cp.ReadFrameInto(reader,buf)
			if err!=nil || h.Sequence!=i || h.SessionID!=7 || len(p)!=128 || !bytes.Equal(p,bytes.Repeat([]byte{byte(i)},128)) {t.Fatalf("frame %d: %v",i,err)}
		}
		if buffered && c.calls>=1000 {t.Fatalf("read-ahead did not amortize reads: %d",c.calls)}
		if !buffered && c.calls!=2000 {t.Fatalf("unexpected original calls: %d",c.calls)}
		t.Logf("buffered=%v underlying reads=%d",buffered,c.calls)
	}
}
