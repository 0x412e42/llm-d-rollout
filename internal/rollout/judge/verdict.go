// Package judge decides from metrics whether the canary is worse than stable, and
// whether a cache is warm.
package judge

import (
	"fmt"
	"math"
	"strings"

	"llm-d-rollout/internal/rollout/layout"
)

// WarmUpWindows is how many consecutive windows of cache hit rate must agree
// before the cache counts as warm.
const WarmUpWindows = 3

type Limits struct {
	OverflowPercent        int
	HitRateGapPoints       int
	WarmUpTolerancePercent int
	MinHitRatePercent      int
	MinRequests            int
}

type Verdict int

const (
	Pass Verdict = iota
	Fail
	Inconclusive
	// LowHitRate means that only cache-sensitive criteria are out of bounds,
	// and cache misses can explain it.
	LowHitRate
)

func (v Verdict) severity() int {
	switch v {
	case Pass:
		return 0
	case Inconclusive:
		return 1
	case LowHitRate:
		return 2
	default:
		return 3
	}
}

func Evaluate(check Check, limits Limits, hasHitRate bool, share float64, comparison Comparison) (Verdict, string) {
	stable, canary := comparison.Stable, comparison.Canary
	if canary.Requests == 0 && CanJudgeShare(limits, share, comparison) {
		return Fail, "the canary got no requests at a share of " + layout.FormatShare(share)
	}
	if minimum := float64(limits.MinRequests); stable.Requests < minimum || canary.Requests < minimum {
		return Inconclusive, fmt.Sprintf("needs %d requests per version, got stable %.0f and canary %.0f",
			limits.MinRequests, stable.Requests, canary.Requests)
	}

	var failures []string
	if overflow := 100 * comparison.OverflowRate; overflow > float64(limits.OverflowPercent) {
		failures = append(failures, fmt.Sprintf("%.1f%% of canary requests overflowed", overflow))
	}
	result, reason := Pass, ""
	for _, criterion := range check {
		judged, detail := criterion.judge(limits, hasHitRate, stable, canary)
		switch {
		case judged == Fail:
			failures = append(failures, detail)
		case judged.severity() > result.severity():
			result, reason = judged, detail
		}
	}
	if len(failures) > 0 {
		return Fail, strings.Join(failures, "; ")
	}
	return result, reason
}

// CanJudgeShare reports whether a canary with exactly this share of the
// traffic would get enough requests for a sample.
func CanJudgeShare(limits Limits, share float64, comparison Comparison) bool {
	return comparison.Drawn*share >= float64(limits.MinRequests)
}

// ShareDeviates never fails a check: the router assigns each affinity key to a
// version, so the observed share depends on the keys and does not converge to
// the share that was set. A canary without any requests is a failure instead.
func ShareDeviates(share, observed float64) bool {
	return observed > 0 && math.Abs(observed-share) > min(share, 1-share)/2
}

func (l Limits) ComparableHitRate(stable float64) float64 {
	return stable - float64(l.HitRateGapPoints)/100
}

func Plateaued(samples []CacheSample, limits Limits) bool {
	if len(samples) < WarmUpWindows {
		return false
	}
	lowest, highest := 1.0, 0.0
	for _, sample := range samples {
		if sample.HitRate == nil || sample.Requests < float64(limits.MinRequests) {
			return false
		}
		lowest = min(lowest, *sample.HitRate)
		highest = max(highest, *sample.HitRate)
	}
	return 100*(highest-lowest) <= float64(limits.WarmUpTolerancePercent)
}
