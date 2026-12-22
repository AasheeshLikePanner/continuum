package loadgen

import (
	"encoding/binary"
	"testing"
	"time"

	cp "github.com/aasheesh/continuum/internal/clientproto"
)

func TestReadBatchACKOrderAcrossDeferWindow(t *testing.T) {
	e, peer := verifierPair(t, "tcp4", "127.0.0.1:0")
	if err := peer.SetReadDeadline(time.Now().Add(2 * time.Second)); err != nil {
		t.Fatal(err)
	}
	const session = 9
	e.next = 2 * ackDeferWindow
	e.batchingAck = true
	// Three consecutive cumulative ACKs for one read. The first predates
	// the deferral window, the second crosses it, the last is past the slot.
	// Inject read times, not sleeps, to exercise the exact boundary.
	for i, now := range []int64{e.next - ackDeferWindow - 1, e.next - ackDeferWindow, e.next} {
		var payload [32]byte
		binary.LittleEndian.PutUint64(payload[:], uint64(i))
		frame := cp.EncodeFrame(nil, cp.TypeAck, session, 0, payload[:])
		if !e.stageAck(frame, now) {
			t.Fatalf("ACK %d was not buffered", i)
		}
	}
	e.batchingAck = false
	if err := e.send(e.prependAck(e.owner.ackBatch)); err != nil {
		t.Fatal(err)
	}
	for i := range 3 {
		h, payload, err := cp.ReadFrameInto(peer, make([]byte, 128))
		if err != nil {
			t.Fatal(err)
		}
		a, err := cp.DecodeAck(payload)
		if err != nil || h.Type != cp.TypeAck || h.SessionID != session || a.Sequence != uint64(i) {
			t.Fatalf("wire ACK %d: got sequence %d, type %d, session %d, error %v", i, a.Sequence, h.Type, h.SessionID, err)
		}
	}
}
