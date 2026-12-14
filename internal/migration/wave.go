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
	quiesceAt:=monoNow()
	var wg sync.WaitGroup
	for i:=range groups{
		wg.Add(1)
		go func(i int){
			defer wg.Done()
			groups[i].prep,_,groups[i].err=groups[i].owner.Quiesce(c.opts.BatchConns,c.opts.BatchBytes)
		}(i)
	}
	wg.Wait()
	quiescedAt:=monoNow()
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
	if c.opts.PipelinePrepare && len(groups)>1{
		n,drained,err:=c.preparePipelined(ctrl,groups,ids,peerPID,peerBuild)
		sent=n
		if err!=nil{
			if drained{return failPrepare(err)}
			// A reply may be pending or untrusted. Do not restore or
			// attempt COMMIT. The outer coordinator uses confirmed peer
			// death before restoration, or preserves committed ownership.
			c.stats.Counters.MigrationAborts.Add(1)
			return err
		}
	}else{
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
	}
	preparedAt:=monoNow()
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
	if c.trace!=nil{n:=0;for _,g:=range groups{n+=len(g.prep)};c.trace.observe(n,quiescedAt-quiesceAt,preparedAt-quiescedAt,now-preparedAt,monoNow()-now)}
	c.mu.Lock()
	c.pendingWave=nil
	c.sentCommit=false
	c.committed+=len(groups)
	c.mu.Unlock()
	return nil
}

// At most eight negotiated PREPARE records are outstanding. Each contains
// its own SCM_RIGHTS record and checksum; the successor performs no I/O
// before COMMIT_WAVE. Only a completely drained and validated response
// stream permits immediate ABORT/restore on an explicit rejection.
func(c *Coordinator)preparePipelined(ctrl *Control,groups []waveBatch,ids []uint64,peerPID int,peerBuild string)(sent int,drained bool,err error){
	totals:=make([]int,len(groups))
	for i,g:=range groups{
		ids[i]=g.id
		c.setPhase("preparing-wave",g.id,peerPID,peerBuild)
		fds:=make([]int,len(g.prep));snaps:=make([][]byte,len(g.prep))
		for j,p:=range g.prep{fds[j]=p.FD;snaps[j]=p.Snapshot;totals[i]+=len(p.Snapshot)}
		payload,e:=EncodePrepare(snaps)
		if e!=nil{return sent,false,e}
		sent=i+1
		if e=ctrl.Send(MsgPrepare,g.id,payload,fds);e!=nil{return sent,false,e}
	}
	var rejected error
	for i,g:=range groups{
		typ,id,payload,fds,e:=ctrl.Recv()
		nfds:=len(fds);CloseFDs(fds)
		if e!=nil{return sent,false,e}
		if typ!=MsgPrepared || id!=g.id || nfds!=0{return sent,false,fmt.Errorf("migration: invalid pipelined PREPARED for %d",g.id)}
		result,detail,e:=DecodeAck(payload)
		if e!=nil{return sent,false,e}
		if result!=ResultOK{
			if rejected==nil{rejected=fmt.Errorf("migration: peer rejected prepare (%d): %s",result,detail)}
		}else{
			c.stats.Counters.MigrationBytes.Add(int64(totals[i]))
		}
	}
	return sent,true,rejected
}
