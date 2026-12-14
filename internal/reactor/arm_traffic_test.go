package reactor

import (
	"testing"
	"github.com/aasheesh/continuum/internal/session"
)

func TestArmTrafficOnce(t *testing.T) {
	r := &Reactor{sessions: sessionTable{}}
	for i:=uint32(0);i<100;i++ {
		s:= &Session{State:session.New(uint64(i+1),1000000000,128),timerIndex:-1}
		s.State.SetFlag(session.FlagWelcomed,true)
		r.sessions.put(i,s)
	}
	r.sessions.at(0).State.SetFlag(session.FlagPeerClosed,true)
	r.armTraffic()
	if len(r.timers)!=99 {t.Fatalf("timers=%d",len(r.timers))}
	first:=r.sessions.at(1).State.NextSendAt
	r.armTraffic()
	if r.sessions.at(1).State.NextSendAt!=first || len(r.timers)!=99 {t.Fatal("arm changed an already running schedule")}
}
