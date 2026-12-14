package loadgen

// Exact per-connection extrema from final client state, not aggregate traffic
// divided by connection count. Zero values on any client remain visible.
type ConnectionProgress struct {
 Count int64 `json:"count"`
 MinSent int64 `json:"min_sent"`
 MinReceived int64 `json:"min_received"`
 MinMigrations int64 `json:"min_migrations"`
 MaxMigrations int64 `json:"max_migrations"`
}
func(p *ConnectionProgress)Merge(q ConnectionProgress){
 if q.Count==0{return}
 if p.Count==0{*p=q;return}
 p.Count+=q.Count
 p.MinSent=min(p.MinSent,q.MinSent)
 p.MinReceived=min(p.MinReceived,q.MinReceived)
 p.MinMigrations=min(p.MinMigrations,q.MinMigrations)
 p.MaxMigrations=max(p.MaxMigrations,q.MaxMigrations)
}
func summarizeConnections(clients []*client)ConnectionProgress{
 var p ConnectionProgress
 // Only finalization passes a client slice. Admin statistics pass nil.
 for _,c:=range clients{
  q:=ConnectionProgress{Count:1}
  if c!=nil && progressSafe(c){
   c.mu.Lock()
   q.MinSent=c.sent
   c.mu.Unlock()
   q.MinReceived=int64(c.expectedServer)
   q.MinMigrations=int64(c.migrations)
   q.MaxMigrations=q.MinMigrations
  }
  p.Merge(q)
 }
 return p
}

func progressSafe(c *client)bool{
 if c.ep!=nil{return c.ep.fd<0}
 if c.readerDone==nil || c.writerDone==nil{return false}
 select{case <-c.readerDone:default:return false}
 select{case <-c.writerDone:default:return false}
 return true
}
