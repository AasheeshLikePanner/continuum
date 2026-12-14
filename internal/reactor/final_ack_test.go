package reactor

import(
 "errors"
 "testing"
 "github.com/aasheesh/continuum/internal/protocol"
 "github.com/aasheesh/continuum/internal/session"
 "github.com/aasheesh/continuum/internal/telemetry"
)
func TestFinalAckDigestSurvivesMigration(t *testing.T){
 r:=&Reactor{stats:&telemetry.Server{}}
 s:=&Session{SessionID:71,State:session.New(71,1_000_000_000,128)}
 s.State.SetFlag(session.FlagWelcomed,true)
 s.State.NextOut=3
 s.State.OutDigest=123456
 h:=protocol.Header{Type:protocol.TypeAck,SessionID:71}
 // An earlier cumulative ACK cannot prove the final prefix.
 if err:=r.handleFrame(s,h,(protocol.AckPayload{Sequence:1,Digest:7}).Encode());err!=nil{t.Fatal(err)}
 if s.State.Flags&session.FlagFinalAckVerified!=0{t.Fatal("earlier ACK treated as final")}
 if err:=r.handleFrame(s,h,(protocol.AckPayload{Sequence:2,Digest:123457}).Encode());!errors.Is(err,protocol.ErrDigest){t.Fatal("incorrect digest accepted",err)}
 if err:=r.handleFrame(s,h,(protocol.AckPayload{Sequence:2,Digest:123456}).Encode());err!=nil{t.Fatal(err)}
 if s.State.Flags&session.FlagFinalAckVerified==0{t.Fatal("final proof missing")}
 encoded,err:=s.State.Encode(protocol.MaxFrame,65536);if err!=nil{t.Fatal(err)}
 next,err:=session.Decode(encoded,protocol.MaxFrame,65536,protocol.Version);if err!=nil{t.Fatal(err)}
 if next.Flags&session.FlagFinalAckVerified==0||next.LastAckedOut!=2||next.OutDigest!=123456{t.Fatal("migration lost final ACK proof")}
 next.NextOut++
 encoded,err=next.Encode(protocol.MaxFrame,65536);if err!=nil{t.Fatal(err)}
 if _,err=session.Decode(encoded,protocol.MaxFrame,65536,protocol.Version);!errors.Is(err,session.ErrSnapshotState){t.Fatal("stale final ACK proof accepted",err)}
}
