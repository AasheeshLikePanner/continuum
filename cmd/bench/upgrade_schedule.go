package main

import (
	"fmt"
	"time"
)

// Preserve the canonical 300s/10-upgrade schedule exactly. Short diagnostic
// windows need proportionate leading and trailing margins: otherwise a 10s
// run silently requests no upgrade at all. The schedule does not guarantee
// that a slow upgrade completes before the deadline; existing gates still
// require completion inside the measured window.
func upgradeSchedule(duration time.Duration, upgrades int) (lead, gap time.Duration, err error) {
	if upgrades < 0 || duration < 10*time.Second {
		return 0, 0, fmt.Errorf("invalid upgrade schedule")
	}
	if upgrades == 0 {
		return 0, 0, nil
	}
	lead, tail := 10*time.Second, 30*time.Second
	if duration < 40*time.Second {
		lead, tail = duration/5, 3*time.Second
	}
	available := duration - lead - tail
	if available < 0 {
		return 0, 0, fmt.Errorf("measurement window too short")
	}
	gap = max(3*time.Second, available/time.Duration(upgrades))
	if time.Duration(upgrades-1) > available/gap {
		return 0, 0, fmt.Errorf("measurement window %s cannot schedule %d upgrades with at least 3s spacing and a %s trailing margin", duration, upgrades, tail)
	}
	return lead, gap, nil
}
