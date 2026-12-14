package main

import "math"

// measuredRates deliberately fails closed on missing or reset counters.
func measuredRates(samples []sample) (coverage, sent, acked, received float64) {
	if len(samples) < 2 { return }
	a, z := samples[0], samples[len(samples)-1]
	for i := 1; i < len(samples); i++ {
		p, q := samples[i-1], samples[i]
		if !q.T.After(p.T) || q.Sent < p.Sent || q.Acked < p.Acked || q.Received < p.Received { return }
	}
	coverage = z.T.Sub(a.T).Seconds()
	if coverage <= 0 { return 0, 0, 0, 0 }
	return coverage, float64(z.Sent-a.Sent)/coverage, float64(z.Acked-a.Acked)/coverage, float64(z.Received-a.Received)/coverage
}

func meetsRate(actual, target float64) bool {
	return target > 0 && !math.IsInf(target, 0) && !math.IsInf(actual, 0) && actual >= target*0.99
}
