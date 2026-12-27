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
)

func evaluate(check Check, limits Limits, percent int, comparison Comparison) (verdict, string) {
	stable, canary := comparison.Stable, comparison.Canary
	if minimum := float64(limits.MinRequests); stable.Requests < minimum || canary.Requests < minimum {
		return verdictInconclusive, fmt.Sprintf("needs %d requests per version, got stable %.0f and canary %.0f",
			limits.MinRequests, stable.Requests, canary.Requests)
	}

	share := float64(percent) / 100
	noise := shareNoise(share, comparison.Drawn)
	var failures []string
	if increase := 100 * (canary.ErrorRate - stable.ErrorRate); increase > float64(limits.ErrorRateIncreasePercent)+errorRateNoise(stable, canary) {
		failures = append(failures, fmt.Sprintf("error rate %.1f%% vs %.1f%% on stable", 100*canary.ErrorRate, 100*stable.ErrorRate))
	}
	if overflow := 100 * comparison.OverflowRate; overflow > float64(limits.OverflowPercent) {
		failures = append(failures, fmt.Sprintf("%.1f%% of canary requests overflowed", overflow))
	}
	if math.Abs(comparison.ObservedShare-share) > noise {
		failures = append(failures, fmt.Sprintf("observed share %.1f%% vs %d%% set, more than the noise of %.1f points",
			100*comparison.ObservedShare, percent, 100*noise))
	}
	if regressed(stable.ITL, canary.ITL, limits.ITLIncreasePercent) {
		failures = append(failures, fmt.Sprintf("ITL p95 %.4fs vs %.4fs on stable", *canary.ITL, *stable.ITL))
	}
	if check == CheckLatency && regressed(stable.TTFT, canary.TTFT, limits.TTFTIncreasePercent) {
		failures = append(failures, fmt.Sprintf("TTFT p95 %.4fs vs %.4fs on stable", *canary.TTFT, *stable.TTFT))
	}
	if len(failures) > 0 {
		return verdictFail, strings.Join(failures, "; ")
	}

	if noise >= min(share, 1-share) {
		return verdictInconclusive, fmt.Sprintf("%.0f requests are too few to judge a share of %d%%", comparison.Drawn, percent)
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

// requestsPerDraw is an estimate: with affinity the router draws a version once
// per session, so the requests of a session are not independent.
const requestsPerDraw = 10

// shareNoise is two standard deviations of the share that requests show when
// the router draws the canary with probability share.
func shareNoise(share, requests float64) float64 {
	return 2 * math.Sqrt(share*(1-share)*requestsPerDraw/requests)
}

func regressed(stable, canary *float64, limitPercent int) bool {
	return stable != nil && canary != nil && *canary > *stable*(1+float64(limitPercent)/100)
}

func plateaued(samples []CacheSample, limits Limits) bool {
	if len(samples) < WarmUpWindows {
		return false
	}
	lowest, highest := samples[0].HitRate, samples[0].HitRate
	for _, sample := range samples {
		if sample.Requests < float64(limits.MinRequests) {
			return false
		}
		lowest = min(lowest, sample.HitRate)
		highest = max(highest, sample.HitRate)
	}
	return 100*(highest-lowest) <= float64(limits.WarmUpTolerancePercent)
}
