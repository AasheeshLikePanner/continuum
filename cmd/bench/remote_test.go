package main
import (
 "os/exec"
 "testing"
)
func TestShellCommandRoundTrip(t *testing.T){
 args:=[]string{"printf","%s","a b'c; $(echo wrong)"}
 got,err:=exec.Command("sh","-c",shellCommand(args)).Output()
 if err!=nil || string(got)!=args[2]{t.Fatalf("%q %v",got,err)}
}
