package migration

import(
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"sync"

	"github.com/aasheesh/continuum/internal/reactor"
)

type waveBatch struct{
	id uint64
	owner *reactor.Reactor
	prep []reactor.Prepared
	err error
}

func encodeWave(ids []uint64)[]byte{
	b:=make([]byte,0,len(ids)*8)
	for _,id:=range ids{b=binary.LittleEndian.AppendUint64(b,id)}
	return b
}
func decodeWave(b []byte)([]uint64,error){
	if len(b)==0 || len(b)%8!=0 || len(b)>8*8{return nil,errors.New("invalid wave size")}
	ids:=make([]uint64,len(b)/8)
	seen:=make(map[uint64]bool,len(ids))
	for i:=range ids{
		ids[i]=binary.LittleEndian.Uint64(b[i*8:])
		if ids[i]==0 || seen[ids[i]]{return nil,errors.New("duplicate or zero wave batch")}
		seen[ids[i]]=true
	}
	return ids,nil
}

// Each wave owns at most Workers*BatchConns quiesced sockets. PREPARE
// remains per batch, while a single irrevocable COMMIT_WAVE authorizes
// concurrent installs on distinct successor reactors.
func(c *Coordinator)migrateWave(ctrl *Control,tid *uint64,peerPID int,peerBuild string)error{
	var groups []waveBatch
	n:=len(c.opts.Reactors)
	for i:=0;i<n && len(groups)<c.opts.Workers;i++{
		r:=c.opts.Reactors[c.nextReactor%n]
		c.nextReactor++
		if r.Active()>0{
			groups=append(groups,waveBatch{id:*tid,owner:r})
			*tid+=2
		}
	}
	if len(groups)==0{return nil}
	var wg sync.WaitGroup
	for i:=range groups{
		wg.Add(1)
		go func(i int){
			defer wg.Done()
			groups[i].prep,_,groups[i].err=groups[i].owner.Quiesce(c.opts.BatchConns,c.opts.BatchBytes)
		}(i)
	}
	wg.Wait()
	var first error
	active:=groups[:0]
	for _,g:=range groups{
		if g.err!=nil && first==nil{first=g.err}
		if len(g.prep)>0{
			active=append(active,g)
			c.stats.Counters.Quiescing.Add(int64(len(g.prep)))
		}
	}
	groups=active
	if len(groups)==0{
		if first!=nil{return first}
		return nil
	}
	c.mu.Lock()
	c.pendingWave=groups
	c.sentCommit=false
	c.mu.Unlock()
	if first!=nil{
		_ = c.RestorePending()
		return first
	}
	ids:=make([]uint64,len(groups))
	sent:=0
	failPrepare:=func(cause error)error{
		// A group can be restored only after all sent preparations are
		// confirmed aborted (or the server reaps a never-committed peer).
		ok:=true
		for _,g:=range groups[:sent]{
			if err:=ctrl.Send(MsgAbort,g.id,nil,nil);err!=nil{ok=false;break}
			typ,id,_,fds,err:=ctrl.Recv()
			CloseFDs(fds)
			if err!=nil || typ!=MsgAborted || id!=g.id{ok=false;break}
		}
		if ok{if err:=c.RestorePending();err!=nil{c.stats.Counters.MigrationAmbiguous.Add(1)}}
		c.stats.Counters.MigrationAborts.Add(1)
		return cause
	}
	for i,g:=range groups{
		ids[i]=g.id
		c.setPhase("preparing-wave",g.id,peerPID,peerBuild)
		fds:=make([]int,len(g.prep))
		snaps:=make([][]byte,len(g.prep))
		total:=0
		for j,p:=range g.prep{fds[j]=p.FD;snaps[j]=p.Snapshot;total+=len(p.Snapshot)}
		payload,err:=EncodePrepare(snaps)
		if err!=nil{return failPrepare(err)}
		sent=i+1
		if err:=ctrl.Send(MsgPrepare,g.id,payload,fds);err!=nil{return failPrepare(err)}
		if err:=c.awaitPrepared(ctrl,g.id);err!=nil{return failPrepare(err)}
		c.stats.Counters.MigrationBytes.Add(int64(total))
	}
	waveID:=*tid
	*tid+=2
	payload:=encodeWave(ids)
	c.setPhase("committing-wave",waveID,peerPID,peerBuild)
	c.mu.Lock()
	c.sentCommit=true
	c.mu.Unlock()
	if err:=ctrl.Send(MsgCommitWave,waveID,payload,nil);err!=nil{
		c.ClosePending()
		return err
	}
	typ,id,reply,fds,err:=ctrl.Recv()
	CloseFDs(fds)
	if err!=nil || typ!=MsgActiveWave || id!=waveID || !bytes.Equal(reply,payload){
		c.ClosePending()
		return fmt.Errorf("migration: ambiguous wave activation: %w",errors.Join(ErrCommitAmbiguous,err))
	}
	now:=monoNow()
	for _,g:=range groups{
		for i:=range g.prep{
			c.stats.Handoff.Observe(now-g.prep[i].QuiesceStart)
			g.prep[i].Close()
		}
		c.stats.Batch.Observe(now-g.prep[0].QuiesceStart)
		c.stats.Counters.MigrationBatches.Add(1)
		c.stats.Counters.MigrationConns.Add(int64(len(g.prep)))
		c.stats.Counters.MigratedOut.Add(int64(len(g.prep)))
		c.stats.Counters.Quiescing.Add(-int64(len(g.prep)))
	}
	c.mu.Lock()
	c.pendingWave=nil
	c.sentCommit=false
	c.committed+=len(groups)
	c.mu.Unlock()
	return nil
}
