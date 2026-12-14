package main

import(
 "net/http"
 "net/http/httptest"
 "testing"
 "time"
)
func TestPingShardsConcurrently(t *testing.T){
 arrived:=make(chan struct{},2)
 release:=make(chan struct{})
 server:=httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter,r *http.Request){
  arrived<-struct{}{}
  <-release
  _,_=w.Write([]byte(`{"established":10,"sent":20,"acked":19,"received":15}`))
 }))
 defer server.Close()
 b:=&bench{lgURLs:[]string{server.URL,server.URL}}
 b.cfg.requestTO=2*time.Second
 type result struct{p pong;err error}
 done:=make(chan result,1)
 go func(){p,err:=b.ping();done<-result{p,err}}()
 for i:=0;i<2;i++{
  select{case <-arrived:case <-time.After(time.Second):close(release);t.Fatal("shards sampled serially")}
 }
 close(release)
 r:=<-done
 if r.err!=nil||r.p.Established!=20||r.p.Sent!=40||r.p.Acked!=38||r.p.Received!=30{t.Fatal(r)}
}
