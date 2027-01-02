package rollout

import (
	"context"
	"fmt"
	"time"

	"llm-d-rollout/internal/rollout/judge"
)

// lowHitRate holds the analysis, because a latency at different hit rates compares
// the caches and not the versions.
type lowHitRate struct {
	step       Analyze
	result     judge.Verdict
	comparison judge.Comparison
}

func (h lowHitRate) detect(_ context.Context, t *tick) (bool, error) {
	if h.result != judge.LowHitRate {
		t.state.BelowStableSince = time.Time{}
		return false, nil
	}
	t.state.Inconclusive++
	t.holdBelowStable(*h.comparison.Canary.HitRate, t.spec.Limits.ComparableHitRate(*h.comparison.Stable.HitRate))
	return true, nil
}

func (h lowHitRate) deadline(t *tick) time.Time {
	return t.state.BelowStableSince.Add(h.step.WarmUp.Timeout)
}

// settle only waits: detect ends the hold, and the sample that ends it counts.
func (h lowHitRate) settle(_ context.Context, t *tick) error {
	t.waitUntil(t.now.Add(h.step.Interval), t.hitRateGapTarget())
	return nil
}

func (h lowHitRate) onTimeout(t *tick) {
	t.rollBackCold(h.step.WarmUp.Timeout, t.hitRateGapTarget())
}

func (t *tick) hitRateGapTarget() string {
	return fmt.Sprintf("the canary hit rate to come within %d points of stable", t.spec.Limits.HitRateGapPoints)
}

type lowTraffic struct {
	step   Analyze
	result judge.Verdict
	detail string
	// began is set if an earlier sample had too little traffic.
	began bool
}

func (h lowTraffic) detect(context.Context, *tick) (bool, error) {
	return h.began || h.result == judge.Inconclusive, nil
}

func (h lowTraffic) deadline(t *tick) time.Time {
	return t.state.StepStartedAt.Add(h.step.Timeout)
}

// settle discards the sample that ends the hold: right after traffic returns,
// requests that are still running make up enough of the window to look like errors.
func (h lowTraffic) settle(_ context.Context, t *tick) error {
	if h.result == judge.Inconclusive {
		t.recordInconclusive(h.step, h.detail)
		return nil
	}
	t.state.Inconclusive = 0
	t.state.StableSince = t.now
	t.waitUntil(t.now.Add(t.spec.Window), "a full window of traffic")
	return nil
}

func (h lowTraffic) onTimeout(t *tick) {
	t.rollBack(CauseInsufficientData, fmt.Sprintf("waited %s for %d analysis samples, got %d", h.step.Timeout, h.step.Count, t.state.Samples))
}

func (t *tick) recordInconclusive(step Analyze, detail string) {
	t.state.Inconclusive++
	t.out.Message = "analysis has too little data: " + detail
	if t.state.Inconclusive == step.Count {
		t.warn("AnalysisInconclusive", "holding the current share: "+detail)
	}
}
