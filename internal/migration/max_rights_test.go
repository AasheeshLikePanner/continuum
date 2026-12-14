package migration

import (
	"errors"
	"net"
	"os"
	"testing"

	"golang.org/x/sys/unix"
)

func TestMaxRightsRealSeqpacket(t *testing.T) {
	pair, err := unix.Socketpair(unix.AF_UNIX, unix.SOCK_SEQPACKET|unix.SOCK_CLOEXEC, 0)
	if err != nil { t.Fatal(err) }
	makeControl := func(fd int) *Control {
		f := os.NewFile(uintptr(fd), "control")
		conn, err := net.FileConn(f)
		f.Close()
		if err != nil { t.Fatal(err) }
		uc, ok := conn.(*net.UnixConn)
		if !ok { conn.Close(); t.Fatal("not a UnixConn") }
		return newControl(uc)
	}
	a, b := makeControl(pair[0]), makeControl(pair[1])
	defer a.Close()
	defer b.Close()
	f, err := os.Open("/dev/null")
	if err != nil { t.Fatal(err) }
	defer f.Close()
	fds := make([]int, MaxFDsPerMsg)
	snaps := make([][]byte, MaxFDsPerMsg)
	for i := range fds {
		fds[i] = int(f.Fd())
		snaps[i] = []byte{byte(i)}
	}
	payload, err := EncodePrepare(snaps)
	if err != nil { t.Fatal(err) }
	if err := a.Send(MsgPrepare, 17, payload, fds); err != nil { t.Fatal(err) }
	typ, tid, got, received, err := b.Recv()
	defer CloseFDs(received)
	if err != nil || typ != MsgPrepare || tid != 17 || len(received) != MaxFDsPerMsg { t.Fatalf("recv %d %d %d %v", typ, tid, len(received), err) }
	decoded, err := DecodePrepare(got)
	if err != nil || len(decoded) != MaxFDsPerMsg { t.Fatalf("decode %v", err) }
	seen := make(map[int]bool)
	for i, fd := range received {
		flags, err := unix.FcntlInt(uintptr(fd), unix.F_GETFD, 0)
		if err != nil || flags & unix.FD_CLOEXEC == 0 || seen[fd] || decoded[i][0] != byte(i) { t.Fatalf("bad descriptor at %d: %d %v", i, fd, err) }
		seen[fd] = true
	}
	if err := a.Send(MsgPrepare, 18, nil, append(fds, int(f.Fd()))); !errors.Is(err, ErrFDCount) { t.Fatalf("oversized rights: %v", err) }
	if _, err := EncodePrepare(append(snaps, []byte{1})); !errors.Is(err, ErrFDCount) { t.Fatalf("oversized snapshot batch: %v", err) }
}
