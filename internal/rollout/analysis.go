package rollout

import (
	"fmt"
	"math"
	"strings"
)

type verdict int

const (
	verdictPass verdict = iota
	verdictFail
	verdictInconclusive
	// verdictLowHitRate means that only cache-sensitive criteria are out of bounds,
	// and cache misses can explain it.
	verdictLowHitRate
)

func (v verdict) severity() int {
	switch v {
	case verdictPass:
		return 0
	case verdictInconclusive:
		return 1
	case verdictLowHitRate:
		return 2
	default:
		return 3
	}
}

func evaluate(check Check, spec Spec, share float64, comparison Comparison) (verdict, string) {
	limits := spec.Limits
	stable, canary := comparison.Stable, comparison.Canary
	if canary.Requests == 0 && canJudgeShare(limits, share, comparison) {
		return verdictFail, "the canary got no requests at a share of " + formatShare(share)
	}
	if minimum := float64(limits.MinRequests); stable.Requests < minimum || canary.Requests < minimum {
		return verdictInconclusive, fmt.Sprintf("needs %d requests per version, got stable %.0f and canary %.0f",
			limits.MinRequests, stable.Requests, canary.Requests)
	}

	var failures []string
	if overflow := 100 * comparison.OverflowRate; overflow > float64(limits.OverflowPercent) {
		failures = append(failures, fmt.Sprintf("%.1f%% of canary requests overflowed", overflow))
	}
	result, reason := verdictPass, ""
	for _, criterion := range check {
		judged, detail := criterion.judge(spec, stable, canary)
		switch {
		case judged == verdictFail:
			failures = append(failures, detail)
		case judged.severity() > result.severity():
			result, reason = judged, detail
		}
	}
	if len(failures) > 0 {
		return verdictFail, strings.Join(failures, "; ")
	}
	return result, reason
}

// canJudgeShare reports whether a canary with exactly this share of the
// traffic would get enough requests for a sample.
func canJudgeShare(limits Limits, share float64, comparison Comparison) bool {
	return comparison.Drawn*share >= float64(limits.MinRequests)
}

// shareDeviates never fails a check: the router assigns each affinity key to a
// version, so the observed share depends on the keys and does not converge to
// the share that was set. A canary without any requests is a failure instead.
func shareDeviates(share, observed float64) bool {
	return observed > 0 && math.Abs(observed-share) > min(share, 1-share)/2
}

func (l Limits) comparableHitRate(stable float64) float64 {
	return stable - float64(l.HitRateGapPoints)/100
}

func plateaued(samples []CacheSample, limits Limits) bool {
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
