package main

import(
 "fmt"
 "os"
 "path/filepath"
 "strconv"
 "strings"
 "time"
 "golang.org/x/sys/unix"
)

// Canonical acceptance is intentionally fail-closed. This does not alter
// kernel thresholds or provision machines. Ordinary diagnostics do not use it.
func checkMillionGuard()error{
 if os.Getenv("CONTINUUM_DEDICATED_TEST_HOST")!="1"{return fmt.Errorf("use scripts/accept_million.py on a dedicated server")}
 var lim unix.Rlimit
 if err:=unix.Getrlimit(unix.RLIMIT_NOFILE,&lim);err!=nil||lim.Cur<1004096{return fmt.Errorf("server nofile below 1004096: %v",err)}
 raw,err:=os.ReadFile("/proc/self/cgroup");if err!=nil{return err}
 for _,line:=range strings.Split(string(raw),"\n"){
  if !strings.HasPrefix(line,"0::"){continue}
  cg:=filepath.Join("/sys/fs/cgroup",strings.TrimPrefix(line,"0::"))
  memory,err:=os.ReadFile(filepath.Join(cg,"memory.max"));if err!=nil{return err}
  n,err:=strconv.ParseInt(strings.TrimSpace(string(memory)),10,64)
  if err!=nil||n<8<<30{return fmt.Errorf("finite dedicated memory.max of at least 8 GiB required")}
  swap,err:=os.ReadFile(filepath.Join(cg,"memory.swap.max"))
  if err!=nil||strings.TrimSpace(string(swap))!="0"{return fmt.Errorf("memory.swap.max must be zero")}
  return nil
 }
 return fmt.Errorf("cgroup v2 required")
}

// The remote shell supervises a dedicated user service, so controller
// failure cannot leave an unlimited verifier. An independent service
// deadline, finite memory cgroup, TCP-page and free-memory guards apply.
func guardRemote(r remoteShard,label string,conns int,args []string,deadline time.Duration)string{
 unit:="continuum-"+label
 mem:=strconv.FormatInt(r.MemoryMaxBytes,10)
 reserve:=strconv.FormatInt(r.ReserveBytes/1024,10)
 fd:=strconv.Itoa(conns+1024)
 entry:=`set -eu
cg=$(awk -F: '$1=="0"{print $3}' /proc/self/cgroup)
test -n "$cg"
lim=$(cat "/sys/fs/cgroup$cg/memory.max")
test "$lim" -le "$1"
test "$(cat "/sys/fs/cgroup$cg/memory.swap.max")" = 0
test "$(ulimit -n)" -ge "$2"
shift 2
exec "$@"`
 cmd:=[]string{"systemd-run","--user","--quiet","--wait","--pipe","--collect","--unit="+unit,
  "--property=MemoryMax="+mem,"--property=MemorySwapMax=0","--property=MemoryAccounting=yes",
  "--property=LimitNOFILE="+fd,"--property=RuntimeMaxSec="+strconv.FormatInt(int64(deadline/time.Second),10),
  "--property=KillMode=control-group","--property=TimeoutStopSec=5","/bin/sh","-c",entry,"guard",mem,fd}
 cmd=append(cmd,args...)
 return "unit="+shellQuote(unit)+"; reserve="+reserve+"; "+
 `cleanup(){ systemctl --user stop "$unit.service" >/dev/null 2>&1 || true; }; trap cleanup EXIT; trap 'exit 129' HUP; trap 'exit 130' INT; trap 'exit 143' TERM;
 read lo pressure high < /proc/sys/net/ipv4/tcp_mem; guard=$((high*90/100));
 `+shellCommand(cmd)+` & runner=$!;
 while kill -0 "$runner" 2>/dev/null; do
   free=$(awk '$1=="MemAvailable:"{print $2}' /proc/meminfo);
   pages=$(awk '$1=="TCP:"{for(i=2;i<NF;i++)if($i=="mem"){print $(i+1);exit}}' /proc/net/sockstat);
   if [ -z "$free" ] || [ -z "$pages" ] || [ "$free" -lt "$reserve" ] || [ "$pages" -ge "$guard" ]; then
     echo "remote resource guard aborted: available_kb=$free tcp_pages=$pages" >&2;
     cleanup; wait "$runner" || true; exit 1;
   fi
   if [ -r /proc/sys/net/netfilter/nf_conntrack_count ] && [ -r /proc/sys/net/netfilter/nf_conntrack_max ]; then
     count=$(cat /proc/sys/net/netfilter/nf_conntrack_count); maximum=$(cat /proc/sys/net/netfilter/nf_conntrack_max);
     if [ "$maximum" -gt 0 ] && [ "$count" -ge "$((maximum-2048))" ]; then
       echo "remote conntrack guard aborted" >&2; cleanup; wait "$runner" || true; exit 1;
     fi
   fi
   sleep 1;
 done;
 wait "$runner"`
}
