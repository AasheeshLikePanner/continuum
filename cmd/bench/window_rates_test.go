package main

import (
	"testing"
	"time"
)

func TestMeasuredRatesIncludeMigrationAndExcludeWarmup(t *testing.T) {
	start := time.Now()
	samples := []sample{
		{T:start, Sent:5000, Acked:5000, Received:5000},
		{T:start.Add(5*time.Second), Sent:10000, Acked:10000, Received:10000},
		{T:start.Add(10*time.Second), Sent:10000, Acked:10000, Received:10000},
	}
	coverage, sent, acked, received := measuredRates(samples)
	if coverage != 10 || sent != 500 || acked != 500 || received != 500 { t.Fatal(coverage,sent,acked,received) }
	if meetsRate(acked,1000) || !meetsRate(990,1000) { t.Fatal("incorrect offered rate gate") }
	samples[2].Acked = 1
	coverage, _, _, _ = measuredRates(samples)
	if coverage != 0 { t.Fatal("counter reset accepted") }
	coverage, _, _, _ = measuredRates(samples[:1])
	if coverage != 0 { t.Fatal("single sample accepted") }
}
