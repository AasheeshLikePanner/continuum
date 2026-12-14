package reactor

// All operations are reactor-owned. The indexed representation uses one
// pointer per allocated token slot and one uint32 per live session. The
// existing 42-bit generation check still decides whether an event is valid.
// Reverse dense iteration supports removing the current entry without
// skipping unvisited sessions; it must not insert new sessions mid-iteration.
type sessionTable struct{
 indexed bool
 bySlot map[uint32]*Session
 slots []*Session
 active []uint32
}
func(t *sessionTable)get(slot uint32)(*Session,bool){
 if !t.indexed{s,ok:=t.bySlot[slot];return s,ok}
 if int(slot)>=len(t.slots){return nil,false}
 s:=t.slots[slot];return s,s!=nil
}
func(t *sessionTable)at(slot uint32)*Session{s,_:=t.get(slot);return s}
func(t *sessionTable)put(slot uint32,s *Session){
 if !t.indexed{
  if t.bySlot==nil{t.bySlot=make(map[uint32]*Session,1024)}
  t.bySlot[slot]=s;return
 }
 if int(slot)>=len(t.slots){t.slots=append(t.slots,make([]*Session,int(slot)+1-len(t.slots))...)}
 if old:=t.slots[slot];old!=nil{s.activeIndex=old.activeIndex}else{
  s.activeIndex=uint32(len(t.active));t.active=append(t.active,slot)
 }
 t.slots[slot]=s
}
func(t *sessionTable)remove(slot uint32){
 if !t.indexed{delete(t.bySlot,slot);return}
 s,ok:=t.get(slot);if !ok{return}
 n:=len(t.active)-1
 i:=int(s.activeIndex)
 last:=t.active[n]
 t.active[i]=last
 t.slots[last].activeIndex=uint32(i)
 t.active=t.active[:n]
 t.slots[slot]=nil
}
func(t *sessionTable)len()int{if t.indexed{return len(t.active)};return len(t.bySlot)}
func(t *sessionTable)each(yield func(uint32,*Session)bool){
 if !t.indexed{for slot,s:=range t.bySlot{if !yield(slot,s){return}};return}
 for i:=len(t.active)-1;i>=0;i--{
  slot:=t.active[i]
  if !yield(slot,t.slots[slot]){return}
 }
}
