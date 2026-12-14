package reactor

import (
	"testing"
	"time"
	"github.com/aasheesh/continuum/internal/telemetry"
)

func TestReadySlicePreservesUnprocessedTokens(t *testing.T){
	r:=&Reactor{stats:&telemetry.Server{},sessions:make(map[uint32]*Session)}
	for i:=0;i<32;i++{r.ready=append(r.ready,makeToken(tokenKindSession,uint32(i),1))}
	r.processReadyUntil(32,time.Now().Add(-time.Second))
	if r.readyHead!=8 || r.computeTimeout()!=0 {t.Fatalf("lost pending work head=%d",r.readyHead)}
	r.processReady(32)
	if r.readyHead!=0 || len(r.ready)!=0 {t.Fatal("pending tokens not consumed")}
}

func TestCommandsPreventBlockingWait(t *testing.T){
	r:=&Reactor{cmds:make(chan command,1)}
	r.cmds<-command{kind:cmdView}
	if r.computeTimeout()!=0{t.Fatal("pending command would sleep")}
}
