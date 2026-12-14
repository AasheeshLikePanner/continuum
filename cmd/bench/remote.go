package main

import (
 "crypto/rand"
 "crypto/sha256"
 "encoding/hex"
 "encoding/json"
 "fmt"
 "io"
 "net"
 "os"
 "os/exec"
 "regexp"
 "strconv"
 "strings"
 "time"
)

// Each verifier host runs the exact same binary. Only admin traffic goes
// through SSH; all DATA sockets connect directly to the one server.
type remoteShard struct {
 Host string `json:"host"`
 Binary string `json:"binary"`
 SourceIPs []string `json:"source_ips"`
 CPUs string `json:"cpus,omitempty"`
 Procs int `json:"procs,omitempty"`
 AdminPort int `json:"admin_port,omitempty"`
 MemoryMaxBytes int64 `json:"memory_max_bytes,omitempty"`
 ReserveBytes int64 `json:"reserve_bytes,omitempty"`
}

var sshHostPattern=regexp.MustCompile(`^[a-zA-Z0-9_][a-zA-Z0-9_.@-]*$`)

func (b *bench) configureRemote() error {
 f,err:=os.Open(b.cfg.remoteInventory)
 if err!=nil{return err};defer f.Close()
 d:=json.NewDecoder(f);d.DisallowUnknownFields()
 if err=d.Decode(&b.remote);err!=nil{return err}
 var extra any
 if err=d.Decode(&extra);err!=io.EOF{return fmt.Errorf("unexpected trailing inventory data")}
 if len(b.remote)==0 || len(b.remote)>b.cfg.conns{return fmt.Errorf("invalid shard count")}
 if !b.cfg.deferTraffic || !b.cfg.loadgenEpoll{return fmt.Errorf("remote mode requires -defer-traffic and -loadgen-epoll")}
 host,_,err:=net.SplitHostPort(b.cfg.listen)
 if err!=nil{return err}
 ip:=net.ParseIP(host)
 if ip==nil || ip.IsUnspecified() || ip.IsLoopback(){return fmt.Errorf("remote data listener must be a concrete non-loopback IP")}
 for _, addr:=range []string{b.cfg.admin,b.cfg.lgAdmin}{
  h,_,e:=net.SplitHostPort(addr)
  if e!=nil || h!="127.0.0.1"{return fmt.Errorf("admin addresses must bind 127.0.0.1")}
 }
 seen:=map[string]bool{}
 endpoints:=map[string]bool{}
 for i,r:=range b.remote {
  if r.AdminPort==0 {r.AdminPort=19001+i;b.remote[i].AdminPort=r.AdminPort}
  if r.AdminPort<1024 || r.AdminPort>65535{return fmt.Errorf("invalid remote admin port for shard %d",i)}
  key:=r.Host+":"+strconv.Itoa(r.AdminPort)
  if endpoints[key]{return fmt.Errorf("duplicate remote admin endpoint %s",key)}
  endpoints[key]=true
  if !sshHostPattern.MatchString(r.Host)|| !strings.HasPrefix(r.Binary,"/") || len(r.SourceIPs)==0 || r.Procs<0{return fmt.Errorf("invalid shard %d",i)}
  if b.cfg.requireMillion && (r.MemoryMaxBytes<512<<20 || r.ReserveBytes<2<<30 || r.Procs!=1 || r.CPUs==""){return fmt.Errorf("million verifier %d requires explicit memory guard and dedicated CPU allocation",i)}
  for _,s:=range r.SourceIPs {
   ip:=net.ParseIP(s)
   if ip==nil||ip.To4()==nil||ip.IsLoopback()||ip.IsUnspecified()||ip.IsMulticast(){return fmt.Errorf("shard %d invalid source IPv4 %q",i,s)}
   key:=ip.String()
   if seen[key]{return fmt.Errorf("source IP reused: %s",key)}
   seen[key]=true
  }
 }
 b.cfg.shards=len(b.remote)
 b.remoteBuilds=make([]string,len(b.remote))
 b.remoteResults=make([]*os.File,len(b.remote))
 return nil
}

func shellQuote(s string) string { return "'"+strings.ReplaceAll(s,"'","'\"'\"'")+"'" }
func shellCommand(args []string) string { q:=make([]string,len(args));for i,s:=range args{q[i]=shellQuote(s)};return strings.Join(q," ") }

func fileSHA(path string)(string,error){
 f,err:=os.Open(path);if err!=nil{return "",err};defer f.Close()
 h:=sha256.New();if _,err=io.Copy(h,f);err!=nil{return "",err}
 return hex.EncodeToString(h.Sum(nil)),nil
}

func (b *bench) startRemote(i int, localAdmin string, conns int) error {
 r:=b.remote[i]
 port:=strconv.Itoa(r.AdminPort)
 hash,err:=fileSHA(b.cfg.loadgenBin);if err!=nil{return err}
 token:=make([]byte,16);if _,err=rand.Read(token);err!=nil{return err}
 label:="remote-"+hex.EncodeToString(token)
 b.remoteBuilds[i]=label
 // Enforce a bounded lifetime on the remote host, independent of the
 // controller's connection. This is a safety deadline, not a test window.
 deadline:=b.cfg.duration+b.cfg.warmup+15*time.Minute
 args:=[]string{"timeout","--kill-after=5s",strconv.FormatInt(int64(deadline/time.Second),10),"env",
  "CONTINUUM_LOADGEN_EPOLL=1","CONTINUUM_DEFER_TRAFFIC=1","CONTINUUM_COORDINATED_DRAIN=1","CONTINUUM_REMOTE_CLOCK=1"}
 for _,key:=range []string{"CONTINUUM_SHORT_READ","CONTINUUM_DYNAMIC_OUT","CONTINUUM_VERIFIER_BUCKETS"}{if val,ok:=os.LookupEnv(key);ok{args=append(args,key+"="+val)}}
 if r.Procs>0{args=append(args,"GOMAXPROCS="+strconv.Itoa(r.Procs))}
 if r.CPUs!=""{args=append(args,"taskset","-c",r.CPUs)}
 args=append(args,r.Binary,"--conns",strconv.Itoa(conns),"--rate",strconv.FormatFloat(b.cfg.rate,'f',-1,64),
  "--payload",strconv.Itoa(b.cfg.payload),"--connect-rate",strconv.Itoa(b.cfg.connectRate),"--addr",b.cfg.listen,
  "--admin","127.0.0.1:"+port,"--source-ips",strings.Join(r.SourceIPs,","),"--build",label)
 // Binary integrity and descriptor headroom are checked remotely before
 // any data socket opens. JSON is the verifier's sole stdout output.
 script:="set -eu; test \"$(sha256sum "+shellQuote(r.Binary)+" | cut -d ' ' -f 1)\" = "+shellQuote(hash)+"; "+
  "limit=$(ulimit -n); test \"$limit\" = unlimited || test \"$limit\" -ge "+strconv.Itoa(conns+1024)+" || { echo insufficient-remote-descriptors >&2; exit 1; }; "
 if b.cfg.requireMillion{script+=guardRemote(r,label,conns,args,deadline)}else{script+="exec "+shellCommand(args)}
 cmd:=exec.Command("ssh","-T","-o","BatchMode=yes","-o","StrictHostKeyChecking=yes","-o","ExitOnForwardFailure=yes","-o","ConnectTimeout=10","-o","ServerAliveInterval=5","-o","ServerAliveCountMax=3","-L",localAdmin+":127.0.0.1:"+port,"--",r.Host,script)
 out,err:=os.Create(b.loadgenJSONPath(i));if err!=nil{return err}
 cmd.Stdout=out;cmd.Stderr=b.loadgenLogs[i]
 if err=cmd.Start();err!=nil{out.Close();return err}
 b.remoteResults[i]=out
 b.loadgenCmds=append(b.loadgenCmds,cmd)
 go func(){err:=cmd.Wait();if e:=out.Close();err==nil{err=e};b.loadgenDone[i]<-err}()
 return nil
}
