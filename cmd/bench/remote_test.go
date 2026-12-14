package main
import (
 "os/exec"
 "os"
 "path/filepath"
 "testing"
)
func TestShellCommandRoundTrip(t *testing.T){
 args:=[]string{"printf","%s","a b'c; $(echo wrong)"}
 got,err:=exec.Command("sh","-c",shellCommand(args)).Output()
 if err!=nil || string(got)!=args[2]{t.Fatalf("%q %v",got,err)}
}

func TestRemotePortPlan(t *testing.T){
 path:=filepath.Join(t.TempDir(),"inventory.json")
 data:=`[{"host":"client","binary":"/tmp/loadgen","source_ips":["10.0.0.2"]},{"host":"client","binary":"/tmp/loadgen","source_ips":["10.0.0.3"]}]`
 if err:=os.WriteFile(path,[]byte(data),0600);err!=nil{t.Fatal(err)}
 b:=&bench{}
 b.cfg.remoteInventory=path;b.cfg.conns=100;b.cfg.listen="10.0.0.1:9000";b.cfg.admin="127.0.0.1:9001";b.cfg.lgAdmin="127.0.0.1:9101";b.cfg.deferTraffic=true;b.cfg.loadgenEpoll=true
 if err:=b.configureRemote();err!=nil{t.Fatal(err)}
 if b.remote[0].AdminPort!=19001||b.remote[1].AdminPort!=19002{t.Fatal(b.remote)}
 if _,err:=shardAddr("127.0.0.1:65535",1);err==nil{t.Fatal("accepted port overflow")}
}
