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
	// verdictLowHitRate means that only TTFT is out of bounds, and cache misses
	// can explain it.
	verdictLowHitRate
)

// minTailRequests is needed per version to compare p99. With fewer requests it
// is close to the maximum, which a single slow request decides.
const minTailRequests = 200

func evaluate(check Check, spec Spec, percent int, comparison Comparison) (verdict, string) {
	limits := spec.Limits
	stable, canary := comparison.Stable, comparison.Canary
	if canary.Requests == 0 && canJudgeShare(limits, percent, comparison) {
		return verdictFail, fmt.Sprintf("the canary got no requests at a share of %d%%", percent)
	}
	if minimum := float64(limits.MinRequests); stable.Requests < minimum || canary.Requests < minimum {
		return verdictInconclusive, fmt.Sprintf("needs %d requests per version, got stable %.0f and canary %.0f",
			limits.MinRequests, stable.Requests, canary.Requests)
	}

	var failures []string
	if increase := 100 * (canary.ErrorRate - stable.ErrorRate); increase > float64(limits.ErrorRateIncreasePercent)+errorRateNoise(stable, canary) {
		failures = append(failures, fmt.Sprintf("error rate %.1f%% vs %.1f%% on stable", 100*canary.ErrorRate, 100*stable.ErrorRate))
	}
	if overflow := 100 * comparison.OverflowRate; overflow > float64(limits.OverflowPercent) {
		failures = append(failures, fmt.Sprintf("%.1f%% of canary requests overflowed", overflow))
	}
	if regressed(stable.ITL, canary.ITL, limits.ITLIncreasePercent) {
		failures = append(failures, fmt.Sprintf("ITL p95 %.4fs vs %.4fs on stable", *canary.ITL, *stable.ITL))
	}
	firstToken, detail := verdictPass, ""
	if check == CheckLatency {
		firstToken, detail = judgeFirstToken(spec, stable, canary)
	}
	if firstToken == verdictFail {
		failures = append(failures, detail)
	}
	if len(failures) > 0 {
		return verdictFail, strings.Join(failures, "; ")
	}
	if firstToken != verdictPass {
		return firstToken, detail
	}

	if stable.ITL == nil || canary.ITL == nil {
		return verdictInconclusive, "no ITL observations"
	}
	if check == CheckLatency && (stable.TTFT == nil || canary.TTFT == nil) {
		return verdictInconclusive, "no TTFT observations"
	}
	return verdictPass, ""
}

// errorRateNoise is the difference, in percentage points, that healthy versions
// can show. The rate combines counters of the router and the model server,
// which are scraped at different moments; the error of both counts grows with
// the square root of the requests.
func errorRateNoise(stable, canary Stats) float64 {
	return 100 * 2 * math.Sqrt(1/stable.Requests+1/canary.Requests)
}

// canJudgeShare reports whether a canary with exactly percent of the traffic
// would get enough requests for a sample.
func canJudgeShare(limits Limits, percent int, comparison Comparison) bool {
	return comparison.Drawn*float64(percent)/100 >= float64(limits.MinRequests)
}

// shareDeviates never fails a check: the router assigns each affinity key to a
// version, so the observed share depends on the keys and does not converge to
// percent. A canary without any requests is a failure instead.
func shareDeviates(percent int, observed float64) bool {
	share := float64(percent) / 100
	return observed > 0 && math.Abs(observed-share) > min(share, 1-share)/2
}

func describeSlowFirstToken(stable, canary Stats, limits Limits) string {
	switch {
	case regressed(stable.TTFT, canary.TTFT, limits.TTFTIncreasePercent):
		return fmt.Sprintf("TTFT p50 %.4fs vs %.4fs on stable", *canary.TTFT, *stable.TTFT)
	case min(stable.Requests, canary.Requests) < minTailRequests:
		return ""
	case regressed(stable.TTFTP99, canary.TTFTP99, limits.TTFTP99IncreasePercent):
		return fmt.Sprintf("TTFT p99 %.4fs vs %.4fs on stable", *canary.TTFTP99, *stable.TTFTP99)
	default:
		return ""
	}
}

func judgeFirstToken(spec Spec, stable, canary Stats) (verdict, string) {
	slow := describeSlowFirstToken(stable, canary, spec.Limits)
	switch {
	case slow == "":
		return verdictPass, ""
	case !spec.Profile.HitRate:
		return verdictFail, slow
	case stable.HitRate == nil || canary.HitRate == nil:
		return verdictInconclusive, slow + ", and no hit rate tells whether cache misses explain it"
	case *canary.HitRate < spec.Limits.comparableHitRate(*stable.HitRate):
		return verdictLowHitRate, slow
	default:
		return verdictFail, slow
	}
}

func (l Limits) comparableHitRate(stable float64) float64 {
	return stable - float64(l.HitRateGapPoints)/100
}

func regressed(stable, canary *float64, limitPercent int) bool {
	return stable != nil && canary != nil && *canary > *stable*(1+float64(limitPercent)/100)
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
