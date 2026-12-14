// Package migration implements the planned handoff protocol between two
// independent Continuum processes. Descriptors are passed over an authenticated
// AF_UNIX SOCK_SEQPACKET channel with SCM_RIGHTS; application state is passed
// separately in a bounded, checksummed record.
package migration

import (
	"crypto/subtle"
	"encoding/binary"
	"errors"
	"fmt"
	"hash/crc32"
	"io"
	"net"
	"os"
	"path/filepath"
	"runtime"
	"sync"
	"time"

	"golang.org/x/sys/unix"
)

const (
	controlMagic   = 0x314e4f43 // "CON1"
	ControlVersion = 1
	controlHeader  = 24
	MaxRecord      = 1 << 20
	MaxFDsPerMsg   = 253 // Linux SCM_MAX_FD
	MaxTokenLen    = 64
)

// Control message types.
const (
	MsgJoin uint8 = iota + 1
	MsgJoinAccept
	MsgJoinReject
	MsgPrepare
	MsgPrepared
	MsgCommit
	MsgActive
	MsgAbort
	MsgAborted
	MsgPrepareListener
	MsgListenerPrepared
	MsgCommitListener
	MsgListenerActive
	MsgShutdown
	MsgShutdownAck
	MsgStatus
	MsgStatusReply
	MsgError
	MsgMetrics
	MsgCommitWave
	MsgActiveWave
)

const (
	ResultOK    uint16 = 0
	ResultReject uint16 = 1
	ResultBusy   uint16 = 2
)

var crcTable = crc32.MakeTable(crc32.Castagnoli)

var (
	ErrRecordShort   = errors.New("migration: control record too short")
	ErrRecordMagic   = errors.New("migration: bad control magic")
	ErrRecordVersion = errors.New("migration: unsupported control version")
	ErrRecordType    = errors.New("migration: unknown control type")
	ErrRecordSize    = errors.New("migration: control record too large")
	ErrRecordCRC     = errors.New("migration: control record checksum mismatch")
	ErrFDCount       = errors.New("migration: unexpected descriptor count")
	ErrTruncated     = errors.New("migration: control message truncated")
)

type record struct {
	Type       uint8
	TransferID uint64
	Payload    []byte
}

func encodeRecord(typ uint8, transferID uint64, payload []byte) ([]byte, error) {
	return encodeRecordInto(nil,typ,transferID,payload)
}

func encodeRecordInto(dst []byte,typ uint8,transferID uint64,payload []byte)([]byte,error){
	if len(payload)>MaxRecord{return nil,ErrRecordSize}
	size:=controlHeader+len(payload)
	if cap(dst)<size {dst=make([]byte,size)}
	b:=dst[:size]
	binary.LittleEndian.PutUint32(b[0:4], controlMagic)
	b[4] = ControlVersion
	b[5] = typ
	b[6],b[7]=0,0 // a reused record must not retain flags
	binary.LittleEndian.PutUint64(b[8:16], transferID)
	binary.LittleEndian.PutUint32(b[16:20], uint32(len(payload)))
	binary.LittleEndian.PutUint32(b[20:24], crc32.Checksum(payload, crcTable))
	copy(b[controlHeader:], payload)
	return b, nil
}

func decodeRecord(b []byte) (record, error) {
	var r record
	if len(b) < controlHeader {
		return r, ErrRecordShort
	}
	if binary.LittleEndian.Uint32(b[0:4]) != controlMagic {
		return r, ErrRecordMagic
	}
	if b[4] != ControlVersion {
		return r, fmt.Errorf("%w: %d", ErrRecordVersion, b[4])
	}
	r.Type = b[5]
	if r.Type < MsgJoin || r.Type > MsgActiveWave {
		return r, fmt.Errorf("%w: %d", ErrRecordType, r.Type)
	}
	r.TransferID = binary.LittleEndian.Uint64(b[8:16])
	n := binary.LittleEndian.Uint32(b[16:20])
	if int(n) > MaxRecord || len(b) != controlHeader+int(n) {
		return r, ErrRecordSize
	}
	r.Payload = b[controlHeader:]
	if crc32.Checksum(r.Payload, crcTable) != binary.LittleEndian.Uint32(b[20:24]) {
		return r, ErrRecordCRC
	}
	return r, nil
}

// Control is one authenticated SOCK_SEQPACKET connection. Reads and writes are
// serialized. A bounded PREPARE wave may send several requests before
// consuming their ordered responses. There is still exactly one reader.
type Control struct {
	uc *net.UnixConn

	writeMu sync.Mutex
	wbuf    []byte // protected by writeMu
	rbuf    []byte
	obuf    []byte
}

func newControl(uc *net.UnixConn) *Control {
	return &Control{
		uc:   uc,
		rbuf: make([]byte, controlHeader+MaxRecord),
		obuf: make([]byte, 4096),
	}
}

// SetControlBuffers enlarges the seqpacket buffer so a 1 MiB state record is
// not fragmented by the kernel's default socket memory limit.
func (c *Control) Close() error {
	if c == nil || c.uc == nil {
		return nil
	}
	return c.uc.Close()
}

func (c *Control) SetControlBuffers() {
	if rc, err := c.uc.SyscallConn(); err == nil {
		_ = rc.Control(func(fd uintptr) {
			_ = unix.SetsockoptInt(int(fd), unix.SOL_SOCKET, unix.SO_SNDBUF, 4<<20)
			_ = unix.SetsockoptInt(int(fd), unix.SOL_SOCKET, unix.SO_RCVBUF, 4<<20)
		})
	}
}

func (c *Control) Send(typ uint8, transferID uint64, payload []byte, fds []int) error {
	if len(fds) > MaxFDsPerMsg {
		return ErrFDCount
	}
	c.writeMu.Lock()
	defer c.writeMu.Unlock()
	rec,err:=encodeRecordInto(c.wbuf,typ,transferID,payload)
	if err!=nil{return err}
	c.wbuf=rec[:0]
	var oob []byte
	if len(fds) > 0 {
		oob = unix.UnixRights(fds...)
	}
	_ = c.uc.SetWriteDeadline(time.Now().Add(10 * time.Second))
	n, _, err := c.uc.WriteMsgUnix(rec, oob, nil)
	if err != nil {
		return fmt.Errorf("send type %d: %w", typ, err)
	}
	if n != len(rec) {
		return io.ErrShortWrite
	}
	return nil
}

// Recv returns one complete record and any descriptors attached to it. The
// caller owns returned fds and must close them on rejection.
func (c *Control) Recv() (typ uint8, transferID uint64, payload []byte, fds []int, err error) {
	oob := c.obuf
	_ = c.uc.SetReadDeadline(time.Now().Add(10 * time.Second))
	n, oobn, flags, _, err := c.uc.ReadMsgUnix(c.rbuf, oob)
	if err != nil {
		return 0, 0, nil, nil, err
	}
	if flags&(unix.MSG_TRUNC|unix.MSG_CTRUNC) != 0 {
		// Descriptors received despite truncation must still be closed.
		closeReceived(oob[:oobn])
		return 0, 0, nil, nil, ErrTruncated
	}
	if oobn > 0 {
		fds, err = parseRights(oob[:oobn])
		if err != nil {
			return 0, 0, nil, nil, err
		}
	}
	if n <= 0 {
		return 0, 0, nil, fds, io.EOF
	}
	r, err := decodeRecord(c.rbuf[:n])
	if err != nil {
		closeFDs(fds)
		return 0, 0, nil, nil, err
	}
	return r.Type, r.TransferID, r.Payload, fds, nil
}

func parseRights(oob []byte) ([]int, error) {
	msgs, err := unix.ParseSocketControlMessage(oob)
	if err != nil {
		return nil, fmt.Errorf("parse control message: %w", err)
	}
	var fds []int
	for i := range msgs {
		rights, err := unix.ParseUnixRights(&msgs[i])
		if err != nil {
			closeFDs(fds)
			return nil, fmt.Errorf("parse rights: %w", err)
		}
		fds = append(fds, rights...)
	}
	if len(fds) > MaxFDsPerMsg {
		closeFDs(fds)
		return nil, ErrFDCount
	}
	// On Linux net.UnixConn.ReadMsgUnix passes MSG_CMSG_CLOEXEC to
	// recvmsg, atomically marking every received descriptor close-on-exec.
	// This helper only parses ancillary bytes obtained by that method.
	// The optional comparison path retains the redundant fcntl per fd.
	if runtime.GOOS!="linux" || os.Getenv("CONTINUUM_REDUNDANT_CLOEXEC")=="1"{
		for _,fd:=range fds{
			if _,err:=unix.FcntlInt(uintptr(fd),unix.F_SETFD,unix.FD_CLOEXEC);err!=nil{
				closeFDs(fds);return nil,fmt.Errorf("received descriptor CLOEXEC: %w",err)
			}
		}
	}
	return fds, nil
}

func closeReceived(oob []byte) {
	msgs, err := unix.ParseSocketControlMessage(oob)
	if err != nil {
		return
	}
	for i := range msgs {
		fds, err := unix.ParseUnixRights(&msgs[i])
		if err == nil {
			closeFDs(fds)
		}
	}
}

func closeFDs(fds []int) {
	for _, fd := range fds {
		if fd >= 0 {
			_ = unix.Close(fd)
		}
	}
}

// CloseFDs is exported for callers that reject a received batch.
func CloseFDs(fds []int) { closeFDs(fds) }

// ---- payload codecs ------------------------------------------------------------

type JoinInfo struct {
	Token           []byte
	PID             uint32
	ProtocolVersion uint16
	SnapshotVersion uint16
	Build           string
}

func (j JoinInfo) Encode() []byte {
	b := make([]byte, 0, 64+len(j.Build))
	b = append(b, byte(len(j.Token)))
	b = append(b, j.Token...)
	b = binary.LittleEndian.AppendUint32(b, j.PID)
	b = binary.LittleEndian.AppendUint16(b, j.ProtocolVersion)
	b = binary.LittleEndian.AppendUint16(b, j.SnapshotVersion)
	b = binary.LittleEndian.AppendUint16(b, uint16(len(j.Build)))
	b = append(b, j.Build...)
	return b
}

func DecodeJoin(b []byte) (JoinInfo, error) {
	var j JoinInfo
	if len(b) < 1 {
		return j, ErrRecordShort
	}
	n := int(b[0])
	if n > MaxTokenLen || len(b) < 1+n+8 {
		return j, ErrRecordShort
	}
	j.Token = append([]byte(nil), b[1:1+n]...)
	p := 1 + n
	j.PID = binary.LittleEndian.Uint32(b[p : p+4])
	j.ProtocolVersion = binary.LittleEndian.Uint16(b[p+4 : p+6])
	j.SnapshotVersion = binary.LittleEndian.Uint16(b[p+6 : p+8])
	if len(b) < p+10 {
		return j, ErrRecordShort
	}
	bl := int(binary.LittleEndian.Uint16(b[p+8 : p+10]))
	if bl > 256 || len(b) != p+10+bl {
		return j, ErrRecordShort
	}
	j.Build = string(b[p+10:])
	return j, nil
}

// JoinAccept is the parent's configuration for a joining child. The child must
// use identical protocol and snapshot versions; compatibility is checked here,
// before any descriptor is passed.
type JoinAccept struct {
	ProtocolVersion uint16
	SnapshotVersion uint16
	Incarnation     uint32
	Reactors        uint32
	IntervalNanos   uint64
	PayloadBytes    uint32
	MaxOut          uint32
	OutHigh         uint32
	Backlog         uint32
	RCVBuf          int32
	SNDBuf          int32
	AdminAddr       string
	OwnerBuild      string
	OwnerPID        uint32
}

func (a JoinAccept) Encode() []byte {
	b := make([]byte, 0, 96+len(a.AdminAddr)+len(a.OwnerBuild))
	b = binary.LittleEndian.AppendUint16(b, a.ProtocolVersion)
	b = binary.LittleEndian.AppendUint16(b, a.SnapshotVersion)
	b = binary.LittleEndian.AppendUint32(b, a.Incarnation)
	b = binary.LittleEndian.AppendUint32(b, a.Reactors)
	b = binary.LittleEndian.AppendUint64(b, a.IntervalNanos)
	b = binary.LittleEndian.AppendUint32(b, a.PayloadBytes)
	b = binary.LittleEndian.AppendUint32(b, a.MaxOut)
	b = binary.LittleEndian.AppendUint32(b, a.OutHigh)
	b = binary.LittleEndian.AppendUint32(b, a.Backlog)
	b = binary.LittleEndian.AppendUint32(b, uint32(a.RCVBuf))
	b = binary.LittleEndian.AppendUint32(b, uint32(a.SNDBuf))
	b = binary.LittleEndian.AppendUint16(b, uint16(len(a.AdminAddr)))
	b = append(b, a.AdminAddr...)
	b = binary.LittleEndian.AppendUint16(b, uint16(len(a.OwnerBuild)))
	b = append(b, a.OwnerBuild...)
	b = binary.LittleEndian.AppendUint32(b, a.OwnerPID)
	return b
}

func DecodeJoinAccept(b []byte) (JoinAccept, error) {
	var a JoinAccept
	const fixed = 2 + 2 + 4 + 4 + 8 + 4 + 4 + 4 + 4 + 4 + 4 + 2
	if len(b) < fixed+2 {
		return a, ErrRecordShort
	}
	p := 0
	a.ProtocolVersion = binary.LittleEndian.Uint16(b[p : p+2]); p += 2
	a.SnapshotVersion = binary.LittleEndian.Uint16(b[p : p+2]); p += 2
	a.Incarnation = binary.LittleEndian.Uint32(b[p : p+4]); p += 4
	a.Reactors = binary.LittleEndian.Uint32(b[p : p+4]); p += 4
	a.IntervalNanos = binary.LittleEndian.Uint64(b[p : p+8]); p += 8
	a.PayloadBytes = binary.LittleEndian.Uint32(b[p : p+4]); p += 4
	a.MaxOut = binary.LittleEndian.Uint32(b[p : p+4]); p += 4
	a.OutHigh = binary.LittleEndian.Uint32(b[p : p+4]); p += 4
	a.Backlog = binary.LittleEndian.Uint32(b[p : p+4]); p += 4
	a.RCVBuf = int32(binary.LittleEndian.Uint32(b[p : p+4])); p += 4
	a.SNDBuf = int32(binary.LittleEndian.Uint32(b[p : p+4])); p += 4
	al := int(binary.LittleEndian.Uint16(b[p : p+2])); p += 2
	if al > 256 || len(b) < p+al+2 {
		return a, ErrRecordShort
	}
	a.AdminAddr = string(b[p : p+al]); p += al
	bl := int(binary.LittleEndian.Uint16(b[p : p+2])); p += 2
	if bl > 256 || len(b) != p+bl+4 {
		return a, ErrRecordShort
	}
	a.OwnerBuild = string(b[p : p+bl]); p += bl
	a.OwnerPID = binary.LittleEndian.Uint32(b[p : p+4])
	return a, nil
}

// EncodePrepare packs N snapshots. Exactly N descriptors must accompany this
// record in descriptor order. Each snapshot carries its own checksum; the
// record checksum covers the whole payload.
func EncodePrepare(snapshots [][]byte) ([]byte, error) {
	if len(snapshots) > MaxFDsPerMsg {
		return nil, ErrFDCount
	}
	n := 4
	for _, s := range snapshots {
		n += 4 + len(s)
	}
	if n > MaxRecord {
		return nil, ErrRecordSize
	}
	b := make([]byte, n)
	binary.LittleEndian.PutUint32(b[0:4], uint32(len(snapshots)))
	p := 4
	for _, s := range snapshots {
		binary.LittleEndian.PutUint32(b[p:p+4], uint32(len(s)))
		p += 4
		copy(b[p:], s)
		p += len(s)
	}
	return b, nil
}

func DecodePrepare(b []byte) ([][]byte, error) {
	if len(b) < 4 {
		return nil, ErrRecordShort
	}
	count := int(binary.LittleEndian.Uint32(b[0:4]))
	if count < 0 || count > MaxFDsPerMsg {
		return nil, ErrFDCount
	}
	snaps := make([][]byte, 0, count)
	p := 4
	for i := 0; i < count; i++ {
		if len(b) < p+4 {
			return nil, ErrRecordShort
		}
		n := int(binary.LittleEndian.Uint32(b[p : p+4]))
		p += 4
		if n < 0 || n > MaxRecord || len(b) < p+n {
			return nil, ErrRecordShort
		}
		snaps = append(snaps, b[p:p+n])
		p += n
	}
	if p != len(b) {
		return nil, ErrRecordShort
	}
	return snaps, nil
}

func EncodeAck(result uint16, detail string) []byte {
	b := make([]byte, 0, 4+len(detail))
	b = binary.LittleEndian.AppendUint16(b, result)
	b = binary.LittleEndian.AppendUint16(b, uint16(len(detail)))
	return append(b, detail...)
}

func DecodeAck(b []byte) (uint16, string, error) {
	if len(b) < 4 {
		return 0, "", ErrRecordShort
	}
	result := binary.LittleEndian.Uint16(b[0:2])
	n := int(binary.LittleEndian.Uint16(b[2:4]))
	if len(b) != 4+n {
		return 0, "", ErrRecordShort
	}
	return result, string(b[4:]), nil
}

func ConstantTimeTokenEqual(a, b []byte) bool {
	return len(a) == len(b) && subtle.ConstantTimeCompare(a, b) == 1
}

// NewControlListener creates a private AF_UNIX SOCK_SEQPACKET listener. The
// containing directory is created 0700 and the socket is chmod 0600; only the
// same UID can connect.
func NewControlListener(path string) (*net.UnixListener, error) {
	dir := filepath.Dir(path)
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return nil, err
	}
	_ = os.Chmod(dir, 0o700)
	_ = os.Remove(path)
	ln, err := net.ListenUnix("unixpacket", &net.UnixAddr{Name: path, Net: "unixpacket"})
	if err != nil {
		return nil, fmt.Errorf("control listen %s: %w", path, err)
	}
	ln.SetUnlinkOnClose(true)
	if err := os.Chmod(path, 0o600); err != nil {
		ln.Close()
		return nil, err
	}
	return ln, nil
}

// DialControl connects a joining child to its parent's control listener.
func DialControl(path string) (*Control, error) {
	uc, err := net.DialUnix("unixpacket", nil, &net.UnixAddr{Name: path, Net: "unixpacket"})
	if err != nil {
		return nil, err
	}
	c := newControl(uc)
	c.SetControlBuffers()
	return c, nil
}

// AcceptControl accepts a child, verifies SO_PEERCRED (same UID, expected PID)
// and the per-upgrade token, then returns the authenticated channel and the
// join metadata (including the child's build identity).
func AcceptControl(ln *net.UnixListener, expectedPID int, token []byte) (*Control, JoinInfo, error) {
	_ = ln.SetDeadline(time.Now().Add(10 * time.Second))
	uc, err := ln.AcceptUnix()
	if err != nil {
		return nil, JoinInfo{}, err
	}
	peerPID, peerUID, err := peerCred(uc)
	if err != nil {
		uc.Close()
		return nil, JoinInfo{}, err
	}
	if int(peerPID) != expectedPID || int(peerUID) != os.Geteuid() {
		uc.Close()
		return nil, JoinInfo{}, fmt.Errorf("migration: peer credential mismatch pid=%d uid=%d", peerPID, peerUID)
	}
	c := newControl(uc)
	c.SetControlBuffers()
	_ = uc.SetReadDeadline(time.Now().Add(10 * time.Second))
	typ, tid, payload, fds, err := c.Recv()
	if err != nil {
		uc.Close()
		return nil, JoinInfo{}, err
	}
	if len(fds) != 0 {
		closeFDs(fds)
		uc.Close()
		return nil, JoinInfo{}, ErrFDCount
	}
	if typ != MsgJoin {
		uc.Close()
		return nil, JoinInfo{}, fmt.Errorf("migration: expected join, got %d", typ)
	}
	ji, err := DecodeJoin(payload)
	if err != nil {
		uc.Close()
		return nil, JoinInfo{}, err
	}
	if !ConstantTimeTokenEqual(ji.Token, token) {
		uc.Close()
		return nil, JoinInfo{}, errors.New("migration: join token mismatch")
	}
	_ = tid
	return c, ji, nil
}

func peerCred(uc *net.UnixConn) (pid uint32, uid uint32, err error) {
	raw, err := uc.SyscallConn()
	if err != nil {
		return 0, 0, err
	}
	var cred *unix.Ucred
	cerr := raw.Control(func(fd uintptr) {
		cred, err = unix.GetsockoptUcred(int(fd), unix.SOL_SOCKET, unix.SO_PEERCRED)
	})
	if cerr != nil {
		return 0, 0, cerr
	}
	if err != nil {
		return 0, 0, err
	}
	return uint32(cred.Pid), cred.Uid, nil
}
