package main

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"
)

func TestDrainWaitsForEveryShard(t *testing.T) {
	var secondReady atomic.Bool
	var drains atomic.Int64
	shard:=func(ready func()bool)*httptest.Server{
		return httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter,r *http.Request){
			_ = json.NewEncoder(w).Encode(drainReady{Ready:ready()})
		}))
	}
	a:=shard(func()bool{return true});defer a.Close()
	z:=shard(secondReady.Load);defer z.Close()
	server:=httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter,r *http.Request){
		if r.URL.Path!="/drain" || !secondReady.Load(){t.Error("premature drain")}
		drains.Add(1)
	}));defer server.Close()
	b:=&bench{lgURLs:[]string{a.URL,z.URL},serverURL:server.URL}
	done:=make(chan error,1)
	go func(){done<-b.drainWhenReady(time.Second)}()
	time.Sleep(60*time.Millisecond)
	if drains.Load()!=0{t.Fatal("drain before second shard")}
	secondReady.Store(true)
	if err:=<-done;err!=nil{t.Fatal(err)}
	if drains.Load()!=1{t.Fatal("drain not issued exactly once")}
}

func TestDrainFailsClosed(t *testing.T){
	shard:=httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter,r *http.Request){
		_ = json.NewEncoder(w).Encode(drainReady{Failed:true,Pending:2})
	}));defer shard.Close()
	server:=httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter,r *http.Request){t.Error("drain issued despite failure")}));defer server.Close()
	b:=&bench{lgURLs:[]string{shard.URL},serverURL:server.URL}
	if err:=b.drainWhenReady(time.Second);err==nil{t.Fatal("failure hidden")}
}
