package main

import(
 "errors"
 "fmt"
 "net"
 "os"
 "strconv"
 "strings"
)

// Use a distinct set of local IPv4 addresses per shard. TCP's four-tuple
// space, not a file-descriptor limit, bounds a single source IP's connections
// to the same destination. Leave 25% of the usable ephemeral ports free.
func loopbackSourcePlan(listen string,counts []int)([][]string,error){
 host,_,err:=net.SplitHostPort(listen)
 if err!=nil{return nil,err}
 ip:=net.ParseIP(host)
 if ip==nil || ip.To4()==nil || !ip.IsLoopback(){return nil,errors.New("automatic source allocation requires a numeric IPv4 loopback destination")}
 raw,err:=os.ReadFile("/proc/sys/net/ipv4/ip_local_port_range")
 if err!=nil{return nil,err}
 var lo,hi int
 if _,err=fmt.Sscan(string(raw),&lo,&hi);err!=nil{return nil,err}
 reserved,err:=os.ReadFile("/proc/sys/net/ipv4/ip_local_reserved_ports")
 if err!=nil{return nil,err}
 return allocateSources(host,counts,lo,hi,string(reserved))
}
func allocateSources(dest string,counts []int,lo,hi int,reserved string)([][]string,error){
 if lo<1 || hi>65535 || hi<lo{return nil,errors.New("invalid ephemeral port range")}
 occupied:=make([]bool,hi-lo+1)
 for _,part:=range strings.Split(strings.TrimSpace(reserved),","){
  if part==""{continue}
  pair:=strings.Split(part,"-")
  if len(pair)>2{return nil,errors.New("invalid reserved port range")}
  a,err:=strconv.Atoi(pair[0]);if err!=nil{return nil,err}
  z:=a
  if len(pair)==2{z,err=strconv.Atoi(pair[1]);if err!=nil{return nil,err}}
  if a<1||z>65535||z<a{return nil,errors.New("invalid reserved ports")}
  for port:=max(a,lo);port<=min(z,hi);port++{occupied[port-lo]=true}
 }
 usable:=len(occupied)
 for _,v:=range occupied{if v{usable--}}
 perIP:=usable*3/4
 if perIP<1{return nil,errors.New("no ephemeral port headroom")}
 out:=make([][]string,len(counts))
 // 127/8 is the Linux IPv4 loopback range. Exclude the destination.
 next:=uint32(0x00400001)
 for i,n:=range counts{
  if n<1{return nil,errors.New("empty loadgen shard")}
  need:=1+(n-1)/perIP
  for len(out[i])<need{
   if next>=0x00800000{return nil,errors.New("loopback address budget exhausted")}
   addr:=fmt.Sprintf("127.%d.%d.%d",(next>>16)&255,(next>>8)&255,next&255)
   next++
   if addr==dest{continue}
   out[i]=append(out[i],addr)
  }
 }
 return out,nil
}
