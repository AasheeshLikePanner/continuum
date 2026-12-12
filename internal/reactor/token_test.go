package reactor

import "testing"

func TestTokenRoundTrip(t *testing.T) {
	cases := []struct {
		kind uint8
		slot uint32
		gen  uint32
	}{
		{tokenKindSession, 0, 0},
		{tokenKindSession, 1, 1},
		{tokenKindSession, 999999, 1023},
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
	tok := makeToken(0xff, 1<<21, 1<<12)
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
