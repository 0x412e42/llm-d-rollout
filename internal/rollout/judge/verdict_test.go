package judge

import (
	"slices"
	"testing"
)

var (
	errorRate     = Signal{Name: "errorRate"}
	tokenP95      = Signal{Name: "itl", Quantile: 0.95}
	firstTokenP50 = Signal{Name: "ttft", Quantile: 0.5}
	firstTokenP99 = Signal{Name: "ttft", Quantile: 0.99}

	health = Check{
		{Name: "errorRate", Signal: errorRate, MaxIncreasePoints: new(5)},
		{Name: "itlP95", Signal: tokenP95, MaxIncreasePercent: new(20)},
	}
	latency = append(slices.Clone(health),
		Criterion{Name: "ttftP50", Signal: firstTokenP50, MaxIncreasePercent: new(20), CacheSensitive: true},
		Criterion{Name: "ttftP99", Signal: firstTokenP99, MaxIncreasePercent: new(100), CacheSensitive: true, MinRequests: 200},
	)
	limits = Limits{OverflowPercent: 5, MinRequests: 20, HitRateGapPoints: 3}
)

func assertVerdict(t *testing.T, check Check, hasHitRate bool, share float64, comparison Comparison, want Verdict) {
	t.Helper()
	if got, detail := Evaluate(check, limits, hasHitRate, share, comparison); got != want {
		t.Errorf("verdict = %d (%s), want %d", got, detail, want)
	}
}

func TestHealthVerdict(t *testing.T) {
	stats := func(requests, errors float64) Stats {
		return Stats{Requests: requests, Signals: map[Signal]*float64{errorRate: &errors, tokenP95: new(0.01)}}
	}
	healthy := stats(100, 0)
	slow := Stats{Requests: 100, Signals: map[Signal]*float64{errorRate: new(0.0), tokenP95: new(0.0121)}}
	silent := Stats{Requests: 100, Signals: map[Signal]*float64{errorRate: new(0.0)}}
	failingAndSilent := Stats{Requests: 100, Signals: map[Signal]*float64{errorRate: new(0.9)}}
	tests := []struct {
		name       string
		comparison Comparison
		want       Verdict
	}{
		{"healthy", Comparison{Stable: healthy, Canary: healthy}, Pass},
		{"slow_tokens", Comparison{Stable: healthy, Canary: slow}, Fail},
		{"error_rate_within_noise", Comparison{Stable: stats(700, 0), Canary: stats(150, 0.12)}, Pass},
		{"same_error_rate_with_more_requests", Comparison{Stable: stats(7000, 0), Canary: stats(5000, 0.12)}, Fail},
		{"many_errors", Comparison{Stable: stats(700, 0), Canary: stats(150, 0.4)}, Fail},
		{"overflow", Comparison{Stable: healthy, Canary: healthy, OverflowRate: 0.2}, Fail},
		{"share_deviates", Comparison{Stable: healthy, Canary: healthy, ObservedShare: 0.9}, Pass},
		{"no_tokens", Comparison{Stable: healthy, Canary: silent}, Inconclusive},
		{"no_tokens_and_many_errors", Comparison{Stable: healthy, Canary: failingAndSilent}, Fail},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			test.comparison.Drawn = 1000
			assertVerdict(t, health, true, 0.1, test.comparison, test.want)
		})
	}
}

func TestCanaryWithoutRequestsFailsOnlyWithEnoughTraffic(t *testing.T) {
	stats := func(requests float64) Stats {
		return Stats{Requests: requests, Signals: map[Signal]*float64{errorRate: new(0.0), tokenP95: new(0.01)}}
	}
	tests := []struct {
		name           string
		share          float64
		stable, canary float64
		want           Verdict
	}{
		{"no_requests", 0.1, 200, 0, Fail},
		{"no_requests_expected_yet", 0.1, 199, 0, Inconclusive},
		{"no_requests_at_a_high_share", 0.95, 30, 0, Fail},
		{"few_requests", 0.1, 1000, 1, Inconclusive},
		{"no_traffic", 0.1, 0, 0, Inconclusive},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			comparison := Comparison{Stable: stats(test.stable), Canary: stats(test.canary), Drawn: test.stable + test.canary}
			assertVerdict(t, health, true, test.share, comparison, test.want)
		})
	}
}

func TestMostSevereVerdictDecides(t *testing.T) {
	criterion := func(name string, cacheSensitive bool) Criterion {
		return Criterion{Name: name, Signal: Signal{Name: name}, MaxIncreasePercent: new(20), CacheSensitive: cacheSensitive}
	}
	silent, slow, failing := criterion("silent", false), criterion("slow", true), criterion("failing", false)
	stats := func(hitRate, value float64) Stats {
		return Stats{Requests: 100, HitRate: &hitRate, Signals: map[Signal]*float64{slow.Signal: &value, failing.Signal: &value}}
	}
	comparison := Comparison{Stable: stats(0.9, 1), Canary: stats(0.5, 2), Drawn: 200}
	tests := map[string]struct {
		check Check
		want  Verdict
	}{
		"low_hit_rate_after_no_data":  {Check{silent, slow}, LowHitRate},
		"low_hit_rate_before_no_data": {Check{slow, silent}, LowHitRate},
		"failure_first":               {Check{failing, slow, silent}, Fail},
		"failure_last":                {Check{silent, slow, failing}, Fail},
	}
	for name, test := range tests {
		t.Run(name, func(t *testing.T) {
			assertVerdict(t, test.check, true, 0.5, comparison, test.want)
		})
	}
}

func TestLatencyVerdict(t *testing.T) {
	const hit, miss = 0.03, 0.38
	stats := func(hitRate *float64, p50, p99 float64) Stats {
		return Stats{Requests: 200, HitRate: hitRate, Signals: map[Signal]*float64{
			errorRate: new(0.0), tokenP95: new(0.01), firstTokenP50: &p50, firstTokenP99: &p99,
		}}
	}
	withFewRequests := func(s Stats) Stats {
		s.Requests--
		return s
	}
	stable := stats(new(0.9), hit, miss)
	slowTail := stats(new(0.9), hit, 2.1*miss)
	coldAndDegraded := stats(new(0.5), miss, miss)
	coldAndDegraded.Signals[tokenP95] = new(0.02)
	noFirstTokens := withFewRequests(stats(new(0.9), hit, miss))
	delete(noFirstTokens.Signals, firstTokenP50)
	delete(noFirstTokens.Signals, firstTokenP99)
	tests := []struct {
		name           string
		stable, canary Stats
		want           Verdict
	}{
		{"same_latencies", stable, stable, Pass},
		{"tail_within_the_limit", stable, stats(new(0.9), hit, 1.9*miss), Pass},
		{"tail_beyond_the_limit", stable, slowTail, Fail},
		{"tail_beyond_the_limit_and_the_gap", stable, stats(new(0.85), hit, 2.1*miss), LowHitRate},
		{"tail_of_few_canary_requests", stable, withFewRequests(slowTail), Pass},
		{"tail_of_few_stable_requests", withFewRequests(stable), slowTail, Pass},
		{"slow_median_of_few_requests", stable, withFewRequests(stats(new(0.9), 1.3*hit, miss)), Fail},
		{"slow_median_within_the_gap", stable, stats(new(0.88), 1.3*hit, miss), Fail},
		{"slow_median_at_a_higher_hit_rate", stable, stats(new(0.95), 1.3*hit, miss), Fail},
		// 95% of the hit rate of stable, but 1.45 times its misses.
		{"slow_median_beyond_the_gap", stable, stats(new(0.855), 1.3*hit, miss), LowHitRate},
		{"fast_beyond_the_gap", stable, stats(new(0.5), hit, miss), Pass},
		{"slow_tokens_beyond_the_gap", stable, coldAndDegraded, Fail},
		{"no_first_tokens", stable, noFirstTokens, Inconclusive},
		{"slow_without_a_canary_hit_rate", stable, stats(nil, miss, miss), Inconclusive},
		{"slow_without_a_stable_hit_rate", stats(nil, hit, miss), stats(new(0.9), miss, miss), Inconclusive},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			assertVerdict(t, latency, true, 0.5, Comparison{Stable: test.stable, Canary: test.canary, Drawn: 400}, test.want)
		})
	}
	t.Run("slow_and_no_hit_rate_in_the_profile", func(t *testing.T) {
		comparison := Comparison{Stable: stats(nil, hit, miss), Canary: stats(nil, miss, miss), Drawn: 400}
		assertVerdict(t, latency, false, 0.5, comparison, Fail)
	})
}
