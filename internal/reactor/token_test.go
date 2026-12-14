package reactor

import (
 "testing"
 "golang.org/x/sys/unix"
)

func TestTokenRoundTrip(t *testing.T) {
	cases := []struct {
		kind uint8
		slot uint32
		gen  uint64
	}{
		{tokenKindSession, 0, 0},
		{tokenKindSession, 1, 1},
		{tokenKindSession, 999999, 1023},
		{tokenKindSession, 999999, genMask},
		{tokenKindWake, 0, 5},
		{tokenKindListen, 0, 0},
	}
	for _, tc := range cases {
		tok := makeToken(tc.kind, tc.slot, tc.gen)
		if got := tokenKind(tok); got != tc.kind {
			t.Fatalf("kind=%d want=%d", got, tc.kind)
		}
		if got := tokenSlot(tok); got != tc.slot {
			t.Fatalf("slot=%d want=%d", got, tc.slot)
		}
		if got := tokenGeneration(tok); got != tc.gen {
			t.Fatalf("gen=%d want=%d", got, tc.gen)
		}
	}
}

func TestTokenIsolatesFields(t *testing.T) {
	a := makeToken(tokenKindSession, 7, 3)
	b := makeToken(tokenKindSession, 7, 4)
	c := makeToken(tokenKindSession, 8, 3)
	d := makeToken(tokenKindWake, 7, 3)
	if a == b || a == c || a == d || b == c {
		t.Fatalf("tokens collide: %x %x %x %x", a, b, c, d)
	}
}

func TestTokenMasksOutOfRangeFields(t *testing.T) {
	tok := makeToken(0xff, 1<<21, 1<<42)
	if tokenKind(tok) != 3 {
		t.Fatalf("kind=%d", tokenKind(tok))
	}
	if tokenSlot(tok) != 0 {
		t.Fatalf("slot=%d", tokenSlot(tok))
	}
	if tokenGeneration(tok) != 0 {
		t.Fatalf("gen=%d", tokenGeneration(tok))
	}
}

func TestTokenGenerationDoesNotRepeat(t *testing.T) {
	a := makeToken(tokenKindSession, 9, 1)
	b := makeToken(tokenKindSession, 9, 1025)
	if a == b { t.Fatal("1024 allocations reused a stale token") }
	ep, err := unix.EpollCreate1(unix.EPOLL_CLOEXEC)
	if err != nil { t.Fatal(err) }
	defer unix.Close(ep)
	fd, err := unix.Eventfd(1, unix.EFD_NONBLOCK|unix.EFD_CLOEXEC)
	if err != nil { t.Fatal(err) }
	defer unix.Close(fd)
	want := makeToken(tokenKindSession, 9, genMask)
	event := tokenEvent(unix.EPOLLIN, want)
	if err := unix.EpollCtl(ep, unix.EPOLL_CTL_ADD, fd, &event); err != nil { t.Fatal(err) }
	var events [1]unix.EpollEvent
	n, err := unix.EpollWait(ep, events[:], 1000)
	if err != nil || n != 1 || eventToken(events[0]) != want { t.Fatalf("epoll token roundtrip n=%d err=%v token=%x want=%x",n,err,eventToken(events[0]),want) }
}

func TestSlotExhaustionAndReuse(t *testing.T) {
	r := &Reactor{nextSlot: maxSlots, nextGen: 1}
	if _, _, _, err := r.allocSlot(); err == nil { t.Fatal("slot exhaustion must return an error") }
	r.freeSlot(7)
	slot, _, a, err := r.allocSlot()
	if err != nil || slot != 7 { t.Fatal(slot,err) }
	r.freeSlot(slot)
	_, _, b, err := r.allocSlot()
	if err != nil || a == b { t.Fatal("reused ownership token") }
	r.freeSlot(slot)
	r.nextGen = genMask+1
	if _, _, _, err := r.allocSlot(); err == nil { t.Fatal("generation exhausted") }
}
