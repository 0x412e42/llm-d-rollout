package rollout

import "testing"

func assertVerdict(t *testing.T, check Check, spec Spec, share float64, comparison Comparison, want verdict) {
	t.Helper()
	if got, detail := evaluate(check, spec, share, comparison); got != want {
		t.Errorf("verdict = %d (%s), want %d", got, detail, want)
	}
}

func TestHealthVerdict(t *testing.T) {
	latency, slow := 0.01, 0.5
	healthy := Stats{Requests: 100, ITL: &latency}
	failing := func(requests, rate float64) Stats {
		return Stats{Requests: requests, ErrorRate: rate, ITL: &latency}
	}
	cold := Stats{Requests: 100, HitRate: new(0.0), ITL: &latency, TTFT: &slow}
	warm := Stats{Requests: 100, HitRate: new(0.9), ITL: &latency, TTFT: &latency}
	tests := []struct {
		name       string
		comparison Comparison
		want       verdict
	}{
		{"healthy", Comparison{Stable: healthy, Canary: healthy, ObservedShare: 0.1}, verdictPass},
		{"cold_canary", Comparison{Stable: warm, Canary: cold, ObservedShare: 0.1}, verdictPass},
		{"error_rate_within_noise", Comparison{Stable: failing(700, 0), Canary: failing(150, 0.12), ObservedShare: 0.1}, verdictPass},
		{"same_error_rate_with_more_requests", Comparison{Stable: failing(7000, 0), Canary: failing(5000, 0.12), ObservedShare: 0.1}, verdictFail},
		{"many_errors", Comparison{Stable: failing(700, 0), Canary: failing(150, 0.4), ObservedShare: 0.1}, verdictFail},
		{"overflow", Comparison{Stable: healthy, Canary: healthy, ObservedShare: 0.1, OverflowRate: 0.2}, verdictFail},
		{"share_deviates", Comparison{Stable: healthy, Canary: healthy, ObservedShare: 0.9}, verdictPass},
		{"no_tokens", Comparison{Stable: healthy, Canary: Stats{Requests: 100}, ObservedShare: 0.1}, verdictInconclusive},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			test.comparison.Drawn = 1000
			assertVerdict(t, CheckHealth, testSpec(), 0.1, test.comparison, test.want)
		})
	}
}

func TestCanaryWithoutRequestsFailsOnlyWithEnoughTraffic(t *testing.T) {
	latency := 0.01
	stats := func(requests float64) Stats { return Stats{Requests: requests, ITL: &latency} }
	tests := []struct {
		name           string
		share          float64
		stable, canary float64
		want           verdict
	}{
		{"no_requests", 0.1, 200, 0, verdictFail},
		{"no_requests_expected_yet", 0.1, 199, 0, verdictInconclusive},
		{"no_requests_at_a_high_share", 0.95, 30, 0, verdictFail},
		{"few_requests", 0.1, 1000, 1, verdictInconclusive},
		{"no_traffic", 0.1, 0, 0, verdictInconclusive},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			comparison := Comparison{Stable: stats(test.stable), Canary: stats(test.canary), Drawn: test.stable + test.canary}
			assertVerdict(t, CheckHealth, testSpec(), test.share, comparison, test.want)
		})
	}
}

func TestLatencyVerdict(t *testing.T) {
	const hit, miss = 0.03, 0.38
	stats := func(hitRate *float64, p50, p99 float64) Stats {
		return Stats{Requests: minTailRequests, HitRate: hitRate, ITL: new(0.01), TTFT: &p50, TTFTP99: &p99}
	}
	withFewRequests := func(s Stats) Stats {
		s.Requests--
		return s
	}
	stable := stats(new(0.9), hit, miss)
	slowTail := stats(new(0.9), hit, 2.1*miss)
	coldAndDegraded := stats(new(0.5), miss, miss)
	coldAndDegraded.ITL = new(0.02)
	tests := []struct {
		name           string
		stable, canary Stats
		want           verdict
	}{
		{"same_latencies", stable, stable, verdictPass},
		{"tail_within_the_limit", stable, stats(new(0.9), hit, 1.9*miss), verdictPass},
		{"tail_beyond_the_limit", stable, slowTail, verdictFail},
		{"tail_beyond_the_limit_and_the_gap", stable, stats(new(0.85), hit, 2.1*miss), verdictLowHitRate},
		{"tail_of_few_canary_requests", stable, withFewRequests(slowTail), verdictPass},
		{"tail_of_few_stable_requests", withFewRequests(stable), slowTail, verdictPass},
		{"slow_median_of_few_requests", stable, withFewRequests(stats(new(0.9), 1.3*hit, miss)), verdictFail},
		{"slow_median_within_the_gap", stable, stats(new(0.88), 1.3*hit, miss), verdictFail},
		{"slow_median_at_a_higher_hit_rate", stable, stats(new(0.95), 1.3*hit, miss), verdictFail},
		// 95% of the hit rate of stable, but 1.45 times its misses.
		{"slow_median_beyond_the_gap", stable, stats(new(0.855), 1.3*hit, miss), verdictLowHitRate},
		{"fast_beyond_the_gap", stable, stats(new(0.5), hit, miss), verdictPass},
		{"slow_tokens_beyond_the_gap", stable, coldAndDegraded, verdictFail},
		{"no_first_tokens", stable, Stats{Requests: 100, HitRate: new(0.9), ITL: new(0.01)}, verdictInconclusive},
		{"slow_without_a_canary_hit_rate", stable, stats(nil, miss, miss), verdictInconclusive},
		{"slow_without_a_stable_hit_rate", stats(nil, hit, miss), stats(new(0.9), miss, miss), verdictInconclusive},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			assertVerdict(t, CheckLatency, testSpec(), 0.5, Comparison{Stable: test.stable, Canary: test.canary, Drawn: 400}, test.want)
		})
	}
	t.Run("slow_and_no_hit_rate_in_the_profile", func(t *testing.T) {
		spec := testSpec()
		spec.Profile.HitRate = false
		comparison := Comparison{Stable: stats(nil, hit, miss), Canary: stats(nil, miss, miss), Drawn: 400}
		assertVerdict(t, CheckLatency, spec, 0.5, comparison, verdictFail)
	})
}
