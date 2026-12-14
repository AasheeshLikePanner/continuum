package clientproto

import(
	"encoding/binary"
	"hash/crc32"
)

// StreamFrameSize validates the complete independent wire header before
// the epoll verifier retains any partial body.
func StreamFrameSize(b []byte)(int,error){
	if len(b)<HeaderSize{return 0,ErrShort}
	if binary.LittleEndian.Uint16(b[:2])!=Magic{return 0,ErrMagic}
	if b[2]!=Version{return 0,ErrVersion}
	if b[3]<TypeHello || b[3]>TypeError{return 0,ErrType}
	n:=int(binary.LittleEndian.Uint16(b[6:8]))
	if n>MaxPayload{return 0,ErrLength}
	return HeaderSize+n,nil
}
func ParseStreamFrame(b []byte)(Header,[]byte,[]byte,error){
	var h Header
	n,err:=StreamFrameSize(b)
	if err!=nil{return h,nil,b,err}
	if len(b)<n{return h,nil,b,ErrShort}
	h.Type=b[3];h.Flags=b[4];h.Length=uint16(n-HeaderSize)
	h.Checksum=binary.LittleEndian.Uint32(b[8:12])
	h.SessionID=binary.LittleEndian.Uint64(b[12:20])
	h.Sequence=binary.LittleEndian.Uint64(b[20:28])
	p:=b[HeaderSize:n]
	if crc32.Checksum(p,crcTable)!=h.Checksum{return h,nil,b,ErrChecksum}
	return h,p,b[n:],nil
}
