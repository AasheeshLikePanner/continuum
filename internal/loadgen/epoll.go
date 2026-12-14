// Linux-only independent load generator. One event loop per process, no
// per-connection goroutines or timers. Connection establishment uses bounded
// Go dial workers, after which the original kernel socket is adopted here.
package loadgen

import(
	"container/heap"
	"errors"
	"fmt"
	"net"
	"os"
	"time"
	"golang.org/x/sys/unix"
	cp "github.com/aasheesh/continuum/internal/clientproto"
)

const epQueueLimit=64<<10
const epGlobalQueueLimit=128<<20

type epClient struct{
	c *client
	owner *epLoop
	fd int
	timerIndex int
	bucket *verifierBucket
	prev,nextTimer *epClient
	next int64
	out,partial []byte
	blocked,readQueued,writeQueued,endPending bool
	writeWatched bool
	writeFinished,peerFIN bool
	token int32
	dataRemaining int
	dataStarted int64
}

type epLoop struct{
	d *driver
	clients []*client
	epfd int
	timers epTimers
	buckets verifierBuckets
	bucketTimers bool
	readReady,writeReady []*epClient
	queued int
	pendingData int
	shortRead bool
	dynamicOut bool
	scratch []byte
	payload,frame,ackFrame []byte
	ackPayload [32]byte
}

type epTimers []*epClient
func(h epTimers)Len()int{return len(h)}
func(h epTimers)Less(i,j int)bool{return h[i].next<h[j].next}
func(h epTimers)Swap(i,j int){h[i],h[j]=h[j],h[i];h[i].timerIndex=i;h[j].timerIndex=j}
func(h *epTimers)Push(x any){e:=x.(*epClient);e.timerIndex=len(*h);*h=append(*h,e)}
func(h *epTimers)Pop()any{a:=*h;n:=len(a)-1;e:=a[n];a[n]=nil;*h=a[:n];e.timerIndex=-1;return e}

func takeTCPFD(conn net.Conn)(int,error){
	tc,ok:=conn.(*net.TCPConn)
	if !ok{return -1,errors.New("epoll: expected TCP")}
	// The Go socket is already nonblocking. Duplicate its descriptor
	// directly under RawConn's lifetime guard, instead of File() creating
	// a temporary descriptor and changing its blocking mode.
	raw,err:=tc.SyscallConn()
	if err!=nil{return -1,err}
	fd:=-1
	var dupErr error
	if err=raw.Control(func(original uintptr){fd,dupErr=unix.FcntlInt(original,unix.F_DUPFD_CLOEXEC,0)});err!=nil{
		if fd>=0{unix.Close(fd)}
		return -1,err
	}
	if dupErr!=nil{return -1,dupErr}
	flags,err:=unix.FcntlInt(uintptr(fd),unix.F_GETFL,0)
	if err!=nil || flags&unix.O_NONBLOCK==0{
		unix.Close(fd)
		return -1,fmt.Errorf("adopted TCP descriptor is not nonblocking: %v",err)
	}
	if err=conn.Close();err!=nil{unix.Close(fd);return -1,err}
	return fd,nil
}

func endpointString(sa unix.Sockaddr)string{
	switch a:=sa.(type){
	case *unix.SockaddrInet4:return (&net.TCPAddr{IP:net.IP(a.Addr[:]),Port:a.Port}).String()
	case *unix.SockaddrInet6:
		zone:=""
		if a.ZoneId!=0 {if i,err:=net.InterfaceByIndex(int(a.ZoneId));err==nil{zone=i.Name}}
		return (&net.TCPAddr{IP:net.IP(a.Addr[:]),Port:a.Port,Zone:zone}).String()
	}
	return ""
}
func(e *epClient)sameIdentity()bool{
	cookie,err:=unix.GetsockoptUint64(e.fd,unix.SOL_SOCKET,57)
	if err!=nil || cookie!=e.c.clientCookie{return false}
	local,err:=unix.Getsockname(e.fd);if err!=nil{return false}
	remote,err:=unix.Getpeername(e.fd);if err!=nil{return false}
	return endpointString(local)==e.c.localAddr && endpointString(remote)==e.c.remoteAddr
}
func(e *epClient)close(){
	if e.fd<0{return}
	if l:=e.owner;l!=nil{
		_ = unix.EpollCtl(l.epfd,unix.EPOLL_CTL_DEL,e.fd,nil)
		l.removeTimer(e)
		l.queued-=len(e.out)
		if e.dataRemaining>0{l.pendingData--}
	}
	_ = unix.Close(e.fd);e.fd=-1;e.out=nil;e.partial=nil;e.dataRemaining=0
}

// Advance a DATA record only when the complete frame was accepted by TCP.
// Cumulative acknowledgements can arrive after that point, never before it.
func(e *epClient)written(n int){
	if e.dataRemaining==0{return}
	e.dataRemaining-=min(n,e.dataRemaining)
	if e.dataRemaining!=0{return}
	c:=e.c
	now:=monoNow()
	c.inflight[len(c.inflight)-1].sent=now
	c.recordWindowSend(c.inflight[len(c.inflight)-1].intended,now)
	c.sent++
	c.nextSend++
	c.m.ClientSent.Add(1)
	c.m.WriteLatency.Observe(now-e.dataStarted)
	e.owner.pendingData--
}
func(e *epClient)appendOut(b []byte)error{
	l:=e.owner
	if len(e.out)+len(b)>epQueueLimit || l.queued+len(b)>epGlobalQueueLimit{return errors.New("epoll verifier output budget exceeded")}
	e.out=append(e.out,b...);l.queued+=len(b)
	return nil
}
func(e *epClient)watchWrite(on bool)error{
	if !e.owner.dynamicOut || e.writeWatched==on{return nil}
	events:=uint32(unix.EPOLLIN|unix.EPOLLOUT|unix.EPOLLRDHUP|unix.EPOLLET)
	if !on{events &^= unix.EPOLLOUT}
	ev:=unix.EpollEvent{Events:events,Fd:e.token}
	if err:=unix.EpollCtl(e.owner.epfd,unix.EPOLL_CTL_MOD,e.fd,&ev);err!=nil{return err}
	e.writeWatched=on
	return nil
}
func(e *epClient)send(b []byte)error{
	if e.fd<0{return errors.New("epoll verifier closed")}
	if len(e.out)>0{return e.appendOut(b)}
	for len(b)>0{
		n,err:=unix.Write(e.fd,b)
		if n>0{e.written(n);b=b[n:]}
		if err==unix.EINTR{continue}
		if err==unix.EAGAIN{e.blocked=true;if err:=e.watchWrite(true);err!=nil{return err};return e.appendOut(b)}
		if err!=nil{return err}
		if n==0{return errors.New("epoll write made no progress")}
	}
	return nil
}
func(e *epClient)flush()error{
	if e.blocked || e.fd<0{return nil}
	for i:=0;i<16 && len(e.out)>0;i++{
		n,err:=unix.Write(e.fd,e.out)
		if n>0{e.written(n);e.out=e.out[n:];e.owner.queued-=n}
		if err==unix.EINTR{continue}
		if err==unix.EAGAIN{e.blocked=true;return e.watchWrite(true)}
		if err!=nil{return err}
		if n==0{return errors.New("epoll flush made no progress")}
	}
	if len(e.out)==0{
		e.out=nil
		if err:=e.watchWrite(false);err!=nil{return err}
		if e.endPending{return e.finishWrite()}
	}else if !e.writeQueued{
		e.writeQueued=true;e.owner.writeReady=append(e.owner.writeReady,e)
	}
	return nil
}
// Do not close until all queued ACKs have entered TCP and peer FIN arrived.
func(e *epClient)finishWrite()error{
	if !e.endPending || len(e.out)>0{return nil}
	if !e.writeFinished{
		if err:=unix.Shutdown(e.fd,unix.SHUT_WR);err!=nil{return fmt.Errorf("verifier half-close: %w",err)}
		e.writeFinished=true
	}
	if e.peerFIN{e.c.finish(nil,true)}
	return nil
}
func(e *epClient)generate(now int64){
	c:=e.c
	interval:=int64(c.interval)
	next:=e.next+interval
	missed:=int64(0)
	if next<=now{missed=(now-next)/interval+1;next+=missed*interval}
	if len(e.out)>0 || len(c.inflight)>=64{
		c.m.MissedSchedules.Add(missed+1)
	}else{
		c.m.MissedSchedules.Add(missed)
		c.m.ScheduleLag.Observe(now-e.next)
		l:=e.owner
		p:=l.payload[:c.payload]
		cp.FillPayload(p,c.session,cp.DirClientToServer,c.nextSend)
		frame:=cp.EncodeFrame(l.frame[:0],cp.TypeData,c.session,c.nextSend,p)
		l.frame=frame[:0]
		c.sentDigest=cp.DigestStep(c.sentDigest,c.nextSend,p)
		c.inflight=append(c.inflight,ackRecord{seq:c.nextSend,digest:c.sentDigest,intended:e.next})
		e.dataStarted=monoNow();e.dataRemaining=len(frame);l.pendingData++
		if err:=e.send(frame);err!=nil{c.m.WriteErrors.Add(1);c.fail(err);return}
	}
	e.next=next
	if e.fd>=0{e.owner.updateTimer(e)}
}

func(e *epClient)deliver(h cp.Header,p []byte)bool{
	l,c:=e.owner,e.c
	// Scratch ACK storage is owned by this loop; send copies only an
	// unwritten tail, so no client retains the shared buffer.
	c.ackPayload=l.ackPayload[:]
	c.ackFrame=l.ackFrame[:0]
	ok:=c.handleFrame(h,p,monoNow())
	c.ackPayload=nil;c.ackFrame=nil
	return ok
}
func(e *epClient)consume(b []byte)error{
	for len(b)>0 || len(e.partial)>0{
		if len(e.partial)>0{
			if len(e.partial)<cp.HeaderSize{
				n:=min(cp.HeaderSize-len(e.partial),len(b))
				e.partial=append(e.partial,b[:n]...);b=b[n:]
				if len(e.partial)<cp.HeaderSize{return nil}
			}
			n,err:=cp.StreamFrameSize(e.partial)
			if err!=nil{return err}
			need:=n-len(e.partial)
			if need<0{return cp.ErrLength}
			take:=min(need,len(b))
			e.partial=append(e.partial,b[:take]...);b=b[take:]
			if take<need{return nil}
			h,p,_,err:=cp.ParseStreamFrame(e.partial)
			if err!=nil{return err}
			ok:=e.deliver(h,p)
			e.partial=nil
			if !ok{return nil}
			continue
		}
		h,p,rest,err:=cp.ParseStreamFrame(b)
		if err==cp.ErrShort{e.partial=append([]byte(nil),b...);return nil}
		if err!=nil{return err}
		if !e.deliver(h,p){return nil}
		b=rest
	}
	return nil
}
func(e *epClient)read(allowShort bool)error{
	if e.fd<0 || e.peerFIN{return nil}
	for i:=0;i<16;i++{
		n,err:=unix.Read(e.fd,e.owner.scratch)
		if n>0{
			if err:=e.consume(e.owner.scratch[:n]);err!=nil{
				if errors.Is(err,cp.ErrChecksum){e.c.m.ServerChecksum.Add(1)}
				return err
			}
			if e.fd<0{return nil}
			if allowShort && err==nil && n<len(e.owner.scratch){return nil}
		}
		if err==unix.EINTR{continue}
		if err==unix.EAGAIN{return nil}
		if err!=nil{
			if errors.Is(err,unix.ECONNRESET){e.c.m.Resets.Add(1)}
			return err
		}
		if n==0{
			if !e.endPending || len(e.partial)>0{
				e.c.m.EOFBeforeEnd.Add(1)
				return errors.New("EOF before validated complete END")
			}
			e.peerFIN=true
			return e.finishWrite()
		}
	}
	if !e.readQueued{e.readQueued=true;e.owner.readReady=append(e.owner.readReady,e)}
	return nil
}
func(l *epLoop)service(e *epClient,read,write,allowShort bool){
	if e.fd<0{return}
	if write{if err:=e.flush();err!=nil{e.c.m.WriteErrors.Add(1);e.c.fail(err);return}}
	if read{if err:=e.read(allowShort);err!=nil{e.c.fail(err)}}
}
func epPhase(id uint64,interval int64)int64{
	x:=id^0x6a09e667f3bcc909
	x=(x^(x>>30))*0xbf58476d1ce4e5b9
	x=(x^(x>>27))*0x94d049bb133111eb
	x^=x>>31
	return int64(x%uint64(interval))
}
func(d *driver)runEpoll(clients []*client)(runErr error){
	epfd,err:=unix.EpollCreate1(unix.EPOLL_CLOEXEC)
	if err!=nil{d.finish(clients,d.closing,true);return err}
	defer unix.Close(epfd)
	l:=&epLoop{d:d,clients:clients,epfd:epfd,shortRead:os.Getenv("CONTINUUM_SHORT_READ")=="1",dynamicOut:os.Getenv("CONTINUUM_DYNAMIC_OUT")=="1",bucketTimers:os.Getenv("CONTINUUM_VERIFIER_BUCKETS")=="1",scratch:make([]byte,64<<10),payload:make([]byte,d.cfg.Payload),frame:make([]byte,0,cp.HeaderSize+d.cfg.Payload),ackFrame:make([]byte,0,cp.HeaderSize+32)}
	defer func(){
		for _,c:=range clients{
			if c!=nil && c.ep!=nil && c.ep.fd>=0{
				if runErr!=nil{c.fail(runErr)}else{c.fail(errors.New("unfinished epoll client"))}
			}
		}
	}()
	for i,c:=range clients{
		if c==nil || c.ep==nil{return errors.New("missing established epoll socket")}
		e:=c.ep;e.owner=l
		if !e.sameIdentity(){c.m.CookieChanges.Add(1);return errors.New("TCP identity changed during loadgen adoption")}
		e.token=int32(i+1)
		events:=uint32(unix.EPOLLIN|unix.EPOLLOUT|unix.EPOLLRDHUP|unix.EPOLLET)
		if l.dynamicOut{events &^= unix.EPOLLOUT}
		ev:=unix.EpollEvent{Events:events,Fd:e.token}
		if err:=unix.EpollCtl(epfd,unix.EPOLL_CTL_ADD,e.fd,&ev);err!=nil{return err}
	}
	var events [256]unix.EpollEvent
	eventHead,eventEnd:=0,0
	var armed,stopping,ready bool
	var stopDeadline,endDeadline time.Time
	for d.m.Finished.Load()<int64(len(clients)){
		select{case <-d.abortCh:return errors.New("epoll benchmark aborted");default:}
		if !armed && !stopping{
			select{
			case <-d.startTraffic:
				armed=true;now:=monoNow()
				for _,c:=range clients{if c.ep.fd>=0{c.ep.next=now+epPhase(c.session,int64(c.interval));c.window.origin=c.ep.next;l.updateTimer(c.ep)}}
			default:
			}
		}
		if !stopping{
			select{
			case <-d.stopSend:
				stopping=true;d.stopRequested.Store(true);stopDeadline=time.Now().Add(60*time.Second)
			default:
			}
		}
		if stopping && !ready{
			if l.pendingData==0 && d.m.ClientSent.Load()==d.m.ClientFramesAcked.Load(){
				d.drainState.Store(1);ready=true;endDeadline=time.Now().Add(d.cfg.EndTimeout)
			}else if time.Now().After(stopDeadline){d.drainState.Store(2);return errors.New("epoll pending DATA before drain")}
		}
		if ready && time.Now().After(endDeadline){return errors.New("epoll END deadline")}
		if armed && !stopping{
			limit:=time.Now().Add(time.Millisecond)
			now:=monoNow()
			for n:=0;n<256;n++{
				if n%8==0{
					if !time.Now().Before(limit){break}
					now=monoNow()
				}
				e:=l.dueTimer(now)
				if e==nil{break}
				if e.fd>=0{e.generate(now)}else{l.removeTimer(e)}
			}
		}
		// Bound each phase independently; pending work is not discarded.
		// A large ready burst cannot monopolize all subsequent timer slots.
		l.serviceQueue(true)
		l.serviceQueue(false)
		if eventHead==eventEnd{
			timeout:=5
			if len(l.readReady)>0 || len(l.writeReady)>0{timeout=0}
			if deadline,ok:=l.timerDeadline();!stopping&&ok{
				delta:=deadline-monoNow()
				if delta<=0{timeout=0}else{timeout=min(timeout,int((delta+999999)/1000000))}
			}
			n,err:=unix.EpollWait(epfd,events[:],timeout)
			if err==unix.EINTR{continue}
			if err!=nil{return err}
			eventHead,eventEnd=0,n
		}
		limit:=time.Now().Add(time.Millisecond)
		for n:=0;eventHead<eventEnd && n<128;n++{
			if n>0 && n%8==0 && !time.Now().Before(limit){break}
			ev:=events[eventHead]
			eventHead++
			i:=int(ev.Fd)-1
			if i<0 || i>=len(clients){return fmt.Errorf("invalid epoll client token %d",i)}
			e:=clients[i].ep
			if e.fd<0{continue}
			if ev.Events&unix.EPOLLOUT!=0{e.blocked=false}
			l.service(e,ev.Events&(unix.EPOLLIN|unix.EPOLLRDHUP|unix.EPOLLHUP|unix.EPOLLERR)!=0,ev.Events&unix.EPOLLOUT!=0,l.shortRead && ev.Events&(unix.EPOLLRDHUP|unix.EPOLLHUP|unix.EPOLLERR)==0)
		}
	}
	if !ready{return errors.New("all sockets ended before coordinated drain")}
	return nil
}

// Slice queues by count AND elapsed time. Remove an entry before service;
// service may append the same client to the tail if it exhausts its budget.
func(l *epLoop)serviceQueue(read bool){
	queue:=&l.writeReady
	if read{queue=&l.readReady}
	limit:=time.Now().Add(time.Millisecond)
	initial:=min(len(*queue),128)
	for n:=0;n<initial;n++{
		if n>0 && n%8==0 && !time.Now().Before(limit){break}
		e:=(*queue)[0]
		(*queue)[0]=nil
		*queue=(*queue)[1:]
		if read{e.readQueued=false}else{e.writeQueued=false}
		l.service(e,read,!read,false)
	}
	if len(*queue)==0{*queue=nil}
}
