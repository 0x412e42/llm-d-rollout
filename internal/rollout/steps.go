package rollout

import (
	"context"
	"fmt"
	"time"
)

func (t *tick) progress(ctx context.Context) error {
	if hash := t.spec.stepsHash(); hash != t.state.StepsHash {
		t.state.StepsHash = hash
		t.enterStep(0)
		t.decide("StepsChanged", "steps changed; restarting from the first step")
		return nil
	}
	if t.state.Step >= len(t.spec.Steps) {
		t.state.Phase = PhaseScalingUp
		t.state.StepStartedAt = t.now
		t.decide("PromotionStarted", fmt.Sprintf("all steps passed; scaling version %s to %d replicas",
			t.state.Canary.Version, t.spec.StableReplicas))
		return nil
	}
	step := t.spec.Steps[t.state.Step]
	switch {
	case step.SetWeight != nil:
		return t.setWeight(ctx, *step.SetWeight)
	case !t.state.RouterRestartedAt.IsZero():
		return t.waitForWarmRouter(ctx)
	case step.WarmUp != nil:
		return t.warmUp(ctx, *step.WarmUp)
	default:
		return t.analyze(ctx, *step.Analyze)
	}
}

func (t *tick) enterStep(index int) {
	t.state.Step = index
	t.state.StepStartedAt = t.now
	t.resetSamples()
}

func (t *tick) resetSamples() {
	t.state.LastSampleAt = time.Time{}
	t.state.Samples = 0
	t.state.Failures = 0
	t.state.Inconclusive = 0
	t.state.BelowStableSince = time.Time{}
}

func (t *tick) setWeight(ctx context.Context, step SetWeight) error {
	canary := t.snapshot.Deployments[t.state.Canary.Deployment]
	if canary.Replicas < step.CanaryReplicas {
		if err := t.Workload.Scale(ctx, canary.Name, step.CanaryReplicas); err != nil {
			return fmt.Errorf("scale up canary: %w", err)
		}
	}
	if ready := canary.ready(ClassCanary); ready < step.CanaryReplicas {
		t.waitForProgress(CauseProgressTimeout, fmt.Sprintf("canary pods: %d of %d ready", ready, step.CanaryReplicas))
		return nil
	}
	if t.state.AppliedPercent != step.Percent {
		t.state.AppliedPercent = step.Percent
		t.state.StepStartedAt = t.now
		t.decide("WeightSet", fmt.Sprintf("setting the canary share to %d%%", step.Percent))
		return nil
	}
	acked, err := t.Router.VerifyShare(ctx, t.state.Canary.Version, step.Percent)
	if err != nil {
		return fmt.Errorf("verify share: %w", err)
	}
	if !acked {
		t.waitForProgress(CauseAckTimeout, fmt.Sprintf("the router to apply %d%%", step.Percent))
		return nil
	}
	// Extra pods leave only once the lower share is in effect.
	if canary.Replicas > step.CanaryReplicas {
		if err := t.Workload.Scale(ctx, canary.Name, step.CanaryReplicas); err != nil {
			return fmt.Errorf("scale down canary: %w", err)
		}
	}
	t.state.AckedAt = t.now
	t.state.WarmedAt = time.Time{}
	t.state.ObservedShare = nil
	t.enterStep(t.state.Step + 1)
	t.decide("WeightAcknowledged", fmt.Sprintf("the router applies a canary share of %d%%", step.Percent))
	return nil
}

func (t *tick) warmUp(ctx context.Context, step WarmUp) error {
	if !t.spec.Profile.HitRate {
		t.finishWarmUp()
		t.skipWarmCache()
		return nil
	}
	deadline := t.state.StepStartedAt.Add(step.Timeout)
	if !t.now.Before(deadline) {
		t.endWarmUpAtTimeout(step.Timeout, t.warmUpTarget(step))
		return nil
	}
	// Earlier windows would include the plateau of the previous share.
	next := t.nextSample(t.state.AckedAt.Add(t.spec.plateauTime()), step.Interval)
	if t.now.Before(next) {
		t.waitUntil(earlier(next, deadline), t.warmUpTarget(step))
		return nil
	}
	canary := t.snapshot.Deployments[t.state.Canary.Deployment]
	hitRate, settled, err := t.settledHitRate(ctx, canary.subject())
	if err != nil {
		return err
	}
	stableHitRate, err := t.averageHitRate(ctx, t.snapshot.Deployments[t.state.Stable.Deployment].subject())
	if err != nil {
		return err
	}
	required := requiredHitRate(stableHitRate, step.MinHitRatePercent)
	t.state.LastSampleAt = t.now
	if settled && hitRate < required {
		t.holdBelowStable(hitRate, required)
	}
	if !settled || hitRate < required {
		t.waitUntil(earlier(t.now.Add(step.Interval), deadline), t.warmUpTarget(step))
		return nil
	}
	t.finishWarmUp()
	t.decide("CanaryWarm", fmt.Sprintf("the canary hit rate settled at %.1f%%", 100*hitRate))
	return nil
}

func (t *tick) finishWarmUp() {
	t.state.WarmedAt = t.now
	t.enterStep(t.state.Step + 1)
}

func (t *tick) decideWarm(reason, message string) {
	if !t.spec.Profile.HitRate {
		t.skipWarmCache()
		return
	}
	t.decide(reason, message)
}

func (t *tick) skipWarmCache() {
	t.decide("WarmUpSkipped", fmt.Sprintf("continuing without a check for a warm cache: the metrics profile %s has no hit rate", t.spec.Profile.Name))
}

func (t *tick) holdBelowStable(hitRate, required float64) {
	if !t.state.BelowStableSince.IsZero() {
		return
	}
	t.state.BelowStableSince = t.now
	t.warn("CanaryBelowStableHitRate", fmt.Sprintf("the canary hit rate is %.1f%%, at least %.1f%% is required",
		100*hitRate, 100*required))
}

func (t *tick) endWarmUpAtTimeout(timeout time.Duration, target string) {
	t.rollBack(CauseWarmUpTimeout, fmt.Sprintf("waited %s for %s", timeout, target))
}

func (t *tick) warmUpTarget(step WarmUp) string {
	if t.state.BelowStableSince.IsZero() {
		return "the canary cache to warm up"
	}
	return fmt.Sprintf("the canary hit rate to reach %d%% of stable", step.MinHitRatePercent)
}

func (t *tick) settledHitRate(ctx context.Context, subject Subject) (hitRate float64, settled bool, err error) {
	samples, err := t.cacheSamples(ctx, subject)
	if err != nil || !plateaued(samples, t.spec.Limits) {
		return 0, false, err
	}
	return *samples[len(samples)-1].HitRate, true, nil
}

func (t *tick) cacheSamples(ctx context.Context, subject Subject) ([]CacheSample, error) {
	samples, err := t.Metrics.Warm(ctx, subject, t.spec.Window, WarmUpWindows)
	if err != nil {
		return nil, fmt.Errorf("read hit rate of version %s: %w", subject.Version, err)
	}
	return samples, nil
}

func (t *tick) analyze(ctx context.Context, step Analyze) error {
	deadline := t.state.StepStartedAt.Add(step.Timeout)
	if !t.now.Before(deadline) {
		t.rollBack(CauseInsufficientData, fmt.Sprintf("waited %s for %d analysis samples, got %d", step.Timeout, step.Count, t.state.Samples))
		return nil
	}
	comparableSince := t.state.AckedAt
	if step.Check == CheckLatency {
		comparableSince = t.state.WarmedAt
	}
	if t.state.StableSince.After(comparableSince) {
		comparableSince = t.state.StableSince
	}
	next := t.nextSample(comparableSince.Add(t.spec.Window), step.Interval)
	if t.now.Before(next) {
		target := fmt.Sprintf("analysis sample %d of %d", t.state.Samples+1, step.Count)
		if !t.state.BelowStableSince.IsZero() {
			target = t.hitRateGapTarget()
		}
		t.waitUntil(earlier(next, deadline), target)
		return nil
	}
	stable := t.snapshot.Deployments[t.state.Stable.Deployment]
	canary := t.snapshot.Deployments[t.state.Canary.Deployment]
	comparison, err := t.Metrics.Compare(ctx, stable.subject(), canary.subject(), t.spec.Window)
	if err != nil {
		return fmt.Errorf("compare versions: %w", err)
	}
	t.state.LastSampleAt = t.now
	t.recordShare(comparison)
	t.waitUntil(t.now.Add(step.Interval), "the next analysis sample")

	result, detail := evaluate(step.Check, t.spec, t.state.AppliedPercent, comparison)
	if result == verdictLowHitRate {
		t.holdLowHitRate(step, comparison)
		return nil
	}
	hadLowTraffic := t.state.Inconclusive > 0 && t.state.BelowStableSince.IsZero()
	t.state.BelowStableSince = time.Time{}
	if result == verdictInconclusive {
		t.recordInconclusive(step, detail)
		return nil
	}
	if hadLowTraffic {
		t.endLowTraffic()
		return nil
	}
	t.state.Inconclusive = 0
	t.state.Samples++
	if result == verdictFail {
		t.state.Failures++
		t.warn("AnalysisSampleFailed", detail)
	}
	switch {
	case t.state.Failures > step.FailureLimit:
		t.rollBack(CauseAnalysisFailed, detail)
	case t.state.Samples >= step.Count:
		message := fmt.Sprintf("check %s passed with %d of %d samples failed", step.Check, t.state.Failures, t.state.Samples)
		t.enterStep(t.state.Step + 1)
		t.decide("AnalysisPassed", message)
	}
	return nil
}

func (t *tick) holdLowHitRate(step Analyze, comparison Comparison) {
	t.state.Inconclusive++
	t.holdBelowStable(*comparison.Canary.HitRate, t.spec.Limits.comparableHitRate(*comparison.Stable.HitRate))
	timeout := t.spec.warmUpBefore(t.state.Step).Timeout
	if t.now.Sub(t.state.BelowStableSince) >= timeout {
		t.endWarmUpAtTimeout(timeout, t.hitRateGapTarget())
		return
	}
	t.waitUntil(t.now.Add(step.Interval), t.hitRateGapTarget())
}

func (t *tick) hitRateGapTarget() string {
	return fmt.Sprintf("the canary hit rate to come within %d points of stable", t.spec.Limits.HitRateGapPoints)
}

func (t *tick) recordShare(comparison Comparison) {
	percent, last := t.state.AppliedPercent, t.state.ObservedShare
	if !canJudgeShare(t.spec.Limits, percent, comparison) {
		return
	}
	t.state.ObservedShare = &comparison.ObservedShare
	reported := last != nil && shareDeviates(percent, *last)
	if !reported && shareDeviates(percent, comparison.ObservedShare) {
		t.warn("ShareDeviates", fmt.Sprintf("the canary got %.1f%% of the requests at a share of %d%%", 100*comparison.ObservedShare, percent))
	}
}

// endLowTraffic discards the sample: right after traffic returns, requests that
// are still running make up enough of the window to look like errors.
func (t *tick) endLowTraffic() {
	t.state.Inconclusive = 0
	t.state.StableSince = t.now
	t.waitUntil(t.now.Add(t.spec.Window), "a full window of traffic")
}

func (t *tick) recordInconclusive(step Analyze, detail string) {
	t.state.Inconclusive++
	t.out.Message = "analysis has too little data: " + detail
	if t.state.Inconclusive == step.Count {
		t.warn("AnalysisInconclusive", "holding the current share: "+detail)
	}
}

func (t *tick) nextSample(earliest time.Time, interval time.Duration) time.Time {
	next := t.state.LastSampleAt.Add(interval)
	if t.state.LastSampleAt.IsZero() || next.Before(earliest) {
		return earliest
	}
	return next
}

func earlier(a, b time.Time) time.Time {
	if a.Before(b) {
		return a
	}
	return b
}
