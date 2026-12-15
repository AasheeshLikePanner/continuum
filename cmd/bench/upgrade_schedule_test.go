package main

import (
	"testing"
	"time"
)

func TestUpgradeSchedulePreservesCanonical(t *testing.T) {
	lead, gap, err := upgradeSchedule(300*time.Second, 10)
	if err != nil || lead != 10*time.Second || gap != 26*time.Second {
		t.Fatalf("canonical schedule changed: %s %s %v", lead, gap, err)
	}
}

func TestShortUpgradeSchedule(t *testing.T) {
	for _, seconds := range []int{10, 15, 20, 30} {
		duration := time.Duration(seconds)*time.Second
		lead, gap, err := upgradeSchedule(duration, 2)
		if err != nil || lead <= 0 || gap < 3*time.Second || lead+gap+3*time.Second > duration {
			t.Fatalf("invalid short schedule: %s %s %s %v", duration, lead, gap, err)
		}
	}
	if _, _, err := upgradeSchedule(10*time.Second, 10); err == nil {
		t.Fatal("accepted impossible upgrade schedule")
	}
	if lead, gap, err := upgradeSchedule(10*time.Second, 0); err != nil || lead != 0 || gap != 0 {
		t.Fatal("unexpected zero-upgrade schedule")
	}
}
