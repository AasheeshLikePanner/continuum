package reactor

import (
	"crypto/rand"
	"encoding/binary"
	"fmt"
	"net"
	"sync/atomic"
	"time"

	"golang.org/x/sys/unix"

	"github.com/aasheesh/continuum/internal/telemetry"
)

// ListenTCP creates a raw, non-blocking, close-on-exec listening socket. The
// data path never constructs a net.Listener.
func ListenTCP(addr string, backlog int) (int, error) {
	if backlog <= 0 {
		backlog = 65535
	}
	ta, err := net.ResolveTCPAddr("tcp", addr)
	if err != nil {
		return -1, fmt.Errorf("resolve %q: %w", addr, err)
	}
	family := unix.AF_INET
	if ta.IP != nil && ta.IP.To4() == nil {
		family = unix.AF_INET6
	}
	fd, err := unix.Socket(family, unix.SOCK_STREAM|unix.SOCK_NONBLOCK|unix.SOCK_CLOEXEC, 0)
	if err != nil {
		return -1, fmt.Errorf("socket: %w", err)
	}
	if err := unix.SetsockoptInt(fd, unix.SOL_SOCKET, unix.SO_REUSEADDR, 1); err != nil {
		unix.Close(fd)
		return -1, fmt.Errorf("SO_REUSEADDR: %w", err)
	}
	var sa unix.Sockaddr
	if family == unix.AF_INET {
		ip := ta.IP
		if ip == nil {
			ip = net.IPv4zero
		}
		v4 := ip.To4()
		if v4 == nil {
			unix.Close(fd)
			return -1, fmt.Errorf("not an IPv4 address: %v", ta.IP)
		}
		s4 := &unix.SockaddrInet4{Port: ta.Port}
		copy(s4.Addr[:], v4)
		sa = s4
	} else {
		s6 := &unix.SockaddrInet6{Port: ta.Port}
		copy(s6.Addr[:], ta.IP.To16())
		sa = s6
	}
	if err := unix.Bind(fd, sa); err != nil {
		unix.Close(fd)
		return -1, fmt.Errorf("bind %s: %w", addr, err)
	}
	if err := unix.Listen(fd, backlog); err != nil {
		unix.Close(fd)
		return -1, fmt.Errorf("listen: %w", err)
	}
	return fd, nil
}

// Acceptor owns the listening socket. It is deliberately separate from the
// data reactors so accept backlog handling can never block session I/O.
type Acceptor struct {
	epfd     int
	wakeFD   int
	listenFD int
	backlog  int
	rcvbuf   int
	sndbuf   int

	reactors []*Reactor
	stats    *telemetry.Server
	cmds     chan acceptCommand
	done     chan struct{}
	next     int
	idBase   uint64
	idSeq    atomic.Uint64

	disabled bool
	rearmAt  int64
	stopping bool
}

type acceptCommand struct {
	detach bool
	stop   bool
	reply  chan any
}

func NewAcceptor(listenFD int, reactors []*Reactor, stats *telemetry.Server, backlog, rcvbuf, sndbuf int) (*Acceptor, error) {
	epfd, err := unix.EpollCreate1(unix.EPOLL_CLOEXEC)
	if err != nil {
		return nil, err
	}
	wakeFD, err := unix.Eventfd(0, unix.EFD_NONBLOCK|unix.EFD_CLOEXEC)
	if err != nil {
		unix.Close(epfd)
		return nil, err
	}
	ev := unix.EpollEvent{Events: unix.EPOLLIN, Fd: int32(makeToken(tokenKindWake, 0, 99))}
	if err := unix.EpollCtl(epfd, unix.EPOLL_CTL_ADD, wakeFD, &ev); err != nil {
		unix.Close(wakeFD)
		unix.Close(epfd)
		return nil, err
	}
	var seed [8]byte
	_, _ = rand.Read(seed[:])
	base := binary.LittleEndian.Uint64(seed[:]) | 1
	a := &Acceptor{
		epfd:     epfd,
		wakeFD:   wakeFD,
		listenFD: listenFD,
		backlog:  backlog,
		rcvbuf:   rcvbuf,
		sndbuf:   sndbuf,
		reactors: reactors,
		stats:    stats,
		cmds:     make(chan acceptCommand, 32),
		done:     make(chan struct{}),
		idBase:   base,
	}
	if err := a.arm(); err != nil {
		unix.Close(wakeFD)
		unix.Close(epfd)
		return nil, err
	}
	return a, nil
}

func (a *Acceptor) arm() error {
	ev := unix.EpollEvent{Events: unix.EPOLLIN | unix.EPOLLET, Fd: int32(makeToken(tokenKindListen, 0, 1))}
	return unix.EpollCtl(a.epfd, unix.EPOLL_CTL_ADD, a.listenFD, &ev)
}

// rearm is required after a bounded accept sweep stops with connections still
// queued. Edge-triggered epoll will not report the listener again until it
// transitions, so EPOLL_CTL_MOD is used to trigger another readable edge.
func (a *Acceptor) rearm() error {
	ev := unix.EpollEvent{Events: unix.EPOLLIN | unix.EPOLLET, Fd: int32(makeToken(tokenKindListen, 0, 1))}
	return unix.EpollCtl(a.epfd, unix.EPOLL_CTL_MOD, a.listenFD, &ev)
}

func (a *Acceptor) Start() {
	go a.loop()
}

func (a *Acceptor) wake() {
	var one [8]byte
	one[0] = 1
	_, _ = unix.Write(a.wakeFD, one[:])
}

func (a *Acceptor) loop() {
	defer close(a.done)
	events := make([]unix.EpollEvent, 64)
	for {
		if a.stopping {
			return
		}
		select {
		case c := <-a.cmds:
			if a.handleCommand(c) {
				return
			}
		default:
		}
		timeout := -1
		if a.disabled {
			d := a.rearmAt - monoNow()
			if d <= 0 {
				if err := a.arm(); err == nil {
					a.disabled = false
				} else {
					a.rearmAt = monoNow() + int64(100*time.Millisecond)
				}
				continue
			}
			timeout = int((d + int64(time.Millisecond) - 1) / int64(time.Millisecond))
		}
		n, err := unix.EpollWait(a.epfd, events, timeout)
		if err != nil {
			if err == unix.EINTR {
				continue
			}
			return
		}
		for i := 0; i < n; i++ {
			if tokenKind(uint32(events[i].Fd)) == tokenKindWake {
				var buf [8]byte
				for {
					if _, err := unix.Read(a.wakeFD, buf[:]); err != nil {
						break
					}
				}
				continue
			}
			if a.disabled {
				continue
			}
			if err := a.acceptAll(); err != nil {
				// The listener remains registered; acceptAll applies its own
				// backoff for resource exhaustion.
				continue
			}
		}
	}
}

func (a *Acceptor) handleCommand(c acceptCommand) (stop bool) {
	if c.detach {
		if a.listenFD >= 0 {
			_ = unix.EpollCtl(a.epfd, unix.EPOLL_CTL_DEL, a.listenFD, nil)
		}
		fd := a.listenFD
		a.listenFD = -1
		a.stopping = true
		c.reply <- fd
		unix.Close(a.wakeFD)
		unix.Close(a.epfd)
		return true
	}
	if c.stop {
		a.stopAccept()
		a.stopping = true
		c.reply <- struct{}{}
		unix.Close(a.wakeFD)
		unix.Close(a.epfd)
		return true
	}
	return false
}

func (a *Acceptor) stopAccept() {
	if a.listenFD >= 0 {
		_ = unix.EpollCtl(a.epfd, unix.EPOLL_CTL_DEL, a.listenFD, nil)
		_ = unix.Close(a.listenFD)
		a.listenFD = -1
	}
}

func (a *Acceptor) acceptAll() error {
	perReactor := make([][]NewConn, len(a.reactors))
	for i := range perReactor {
		perReactor[i] = make([]NewConn, 0, 32)
	}
	flush := func() {
		for i := range perReactor {
			if len(perReactor[i]) == 0 {
				continue
			}
			a.reactors[i].AddBatch(perReactor[i])
			perReactor[i] = perReactor[i][:0]
		}
	}
	accepted := 0
	for {
		select {
		case c := <-a.cmds:
			flush()
			if a.handleCommand(c) {
				return nil
			}
		default:
		}
		fd, _, err := unix.Accept4(a.listenFD, unix.SOCK_NONBLOCK|unix.SOCK_CLOEXEC)
		if err != nil {
			if err == unix.EAGAIN || err == unix.EWOULDBLOCK {
				break
			}
			if err == unix.EINTR {
				continue
			}
			if err == unix.EMFILE || err == unix.ENFILE || err == unix.ENOBUFS || err == unix.ENOMEM {
				a.stats.Counters.AcceptErrors.Add(1)
				_ = unix.EpollCtl(a.epfd, unix.EPOLL_CTL_DEL, a.listenFD, nil)
				a.disabled = true
				a.rearmAt = monoNow() + int64(250*time.Millisecond)
				break
			}
			a.stats.Counters.AcceptErrors.Add(1)
			continue
		}
		_ = unix.SetsockoptInt(fd, unix.IPPROTO_TCP, unix.TCP_NODELAY, 1)
		if a.rcvbuf > 0 {
			_ = unix.SetsockoptInt(fd, unix.SOL_SOCKET, unix.SO_RCVBUF, a.rcvbuf)
		}
		if a.sndbuf > 0 {
			_ = unix.SetsockoptInt(fd, unix.SOL_SOCKET, unix.SO_SNDBUF, a.sndbuf)
		}
		target := a.next % len(a.reactors)
		a.next++
		nc := NewConn{FD: fd, SessionID: a.idBase + a.idSeq.Add(1)}
		perReactor[target] = append(perReactor[target], nc)
		accepted++
		if len(perReactor[target]) >= 32 {
			a.reactors[target].AddBatch(perReactor[target])
			perReactor[target] = perReactor[target][:0]
		}
		if accepted >= 4096 {
			// Leave the rest of the backlog for the next loop, but force an
			// edge: an ET registration that stops mid-queue would otherwise
			// never be notified again.
			_ = a.rearm()
			break
		}
	}
	flush()
	return nil
}

// Detach removes the listener from epoll and gives its fd to the caller. The
// acceptor goroutine exits; the fd references the same kernel listening socket
// and may be passed over SCM_RIGHTS. Connections already accepted but still
// queued to reactors are delivered before this returns.
func (a *Acceptor) Detach() (int, error) {
	reply := make(chan any, 1)
	a.cmds <- acceptCommand{detach: true, reply: reply}
	a.wake()
	fd, ok := (<-reply).(int)
	if !ok || fd < 0 {
		return -1, fmt.Errorf("acceptor: detach failed")
	}
	<-a.done
	return fd, nil
}

func (a *Acceptor) Stop() {
	reply := make(chan any, 1)
	select {
	case a.cmds <- acceptCommand{stop: true, reply: reply}:
		a.wake()
		<-reply
		<-a.done
	default:
		<-a.done
	}
}
