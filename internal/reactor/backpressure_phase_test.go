package reactor

import(
	"testing"
	"github.com/aasheesh/continuum/internal/session"
	"github.com/aasheesh/continuum/internal/telemetry"
)

func TestBackpressurePreservesOriginalSlots(t *testing.T) {
	r:=&Reactor{cfg:Config{OutHigh:8,GlobalQueuedMax:1024},stats:&telemetry.Server{}}
	s:=&Session{State:session.New(1,1000000000,128),timerIndex:-1}
	s.State.SetFlag(session.FlagWelcomed,true)
	s.State.NextSendAt=123
	s.State.Out=make([]byte,8)
	r.generateData(s,2000000123)
	if s.State.NextSendAt!=3000000123 || r.stats.Counters.MissedSchedules.Load()!=3 {
		t.Fatal("schedule drift or retry counted as offered slot",s.State.NextSendAt,r.stats.Counters.MissedSchedules.Load())
	}
	if s.State.NextOut!=0 || len(r.timers)!=1 {t.Fatal("blocked timer advanced stream or lost schedule")}
}

func TestBudgetResumeHonorsLocalBackpressure(t *testing.T) {
	r:=&Reactor{cfg:Config{OutHigh:8,GlobalQueuedMax:1024},stats:&telemetry.Server{},sessions:map[uint32]*Session{}}
	s:=&Session{State:session.New(1,1000000000,128),timerIndex:-1,token:makeToken(tokenKindSession,0,1),readPaused:true,budgetPaused:true}
	s.State.Out=make([]byte,8)
	r.sessions[0]=s
	r.budgetPaused=append(r.budgetPaused,s.token)
	r.resumeBudgetPaused()
	if !s.readPaused || s.budgetPaused || len(r.ready)!=0 {t.Fatal("global budget recovery bypassed socket backpressure")}
}
