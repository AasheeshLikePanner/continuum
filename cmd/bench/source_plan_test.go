package main

import "testing"

func TestMillionConnectionSourcePlan(t *testing.T){
 counts:=splitConns(1000000,16)
 plan,err:=allocateSources("127.64.0.1",counts,32768,60999,"40000-40999")
 if err!=nil{t.Fatal(err)}
 seen:=map[string]bool{}
 const capacity=(60999-32768+1-1000)*3/4
 for i,ips:=range plan{
  if len(ips)*capacity<counts[i]{t.Fatal("insufficient tuple headroom")}
  for _,ip:=range ips{
   if ip=="127.64.0.1"||seen[ip]{t.Fatal("source collision")}
   seen[ip]=true
  }
 }
 if _,err:=allocateSources("127.0.0.1",[]int{1},100,101,"100-101");err==nil{t.Fatal("accepted exhausted port range")}
}
