package rollout

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"time"
)

type Step interface {
	run(ctx context.Context, t *tick) error
	validate(spec Spec, earlier []Step) error
	hashed() hashedStep
}

type hashedStep struct {
	SetWeight *int
	Pause     *time.Duration
	Analyze   *Analyze
}

type SetWeight int

type Pause time.Duration

type Analyze struct {
	Check        string
	WarmUp       WarmUp
	Interval     time.Duration
	Count        int
	FailureLimit int
	Timeout      time.Duration
}

type WarmUp struct {
	Timeout           time.Duration
	MinHitRatePercent *int
}

func (t *tick) progress(ctx context.Context) error {
	if hash := t.spec.stepsHash(); hash != t.state.StepsHash {
		t.state.StepsHash = hash
		t.state.Replacement = ReplacementChecked
		t.enterStep(0)
		t.decide("StepsChanged", "steps changed; restarting from the first step")
		return nil
	}
	if t.state.Step >= len(t.spec.Steps) {
		t.state.Phase = PhasePromoting
		t.state.StepStartedAt = t.now
		t.decide("PromotionStarted", fmt.Sprintf("all steps passed; version %s replaces the remaining pods of %s",
			t.state.Canary.Version, t.state.Stable.Version))
		return nil
	}
	return t.spec.Steps[t.state.Step].run(ctx, t)
}

func (t *tick) enterStep(index int) {
	t.state.Step = index
	t.state.StepStartedAt = t.now
	t.resetSamples()
}

func (t *tick) restartStep() {
	t.enterStep(t.state.Step)
}

func (t *tick) resetSamples() {
	t.state.LastSampleAt = time.Time{}
	t.state.Samples = 0
	t.state.Failures = 0
	t.state.Inconclusive = 0
	t.state.BelowStableSince = time.Time{}
}

func (w SetWeight) run(ctx context.Context, t *tick) error {
	done, err := t.moveTo(ctx, t.spec.layoutFor(int(w)))
	if !done || err != nil {
		return err
	}
	t.shareAcknowledged()
	t.enterStep(t.state.Step + 1)
	t.decide("WeightAcknowledged", "the router applies a canary share of "+formatShare(t.state.layout().share()))
	return nil
}

func (w SetWeight) validate(Spec, []Step) error {
	return nil
}

func (w SetWeight) hashed() hashedStep {
	return hashedStep{SetWeight: new(int(w))}
}

func (p Pause) run(_ context.Context, t *tick) error {
	pause := time.Duration(p)
	end := t.state.StepStartedAt.Add(pause)
	if t.now.Before(end) {
		t.waitUntil(end, fmt.Sprintf("the pause of %s to end", pause))
		return nil
	}
	t.enterStep(t.state.Step + 1)
	t.decide("PauseEnded", fmt.Sprintf("the pause of %s is over", pause))
	return nil
}

func (p Pause) validate(Spec, []Step) error {
	if p <= 0 {
		return errors.New("pause must be positive")
	}
	return nil
}

func (p Pause) hashed() hashedStep {
	return hashedStep{Pause: new(time.Duration(p))}
}

func (a Analyze) run(ctx context.Context, t *tick) error {
	if !t.state.RouterRestartedAt.IsZero() {
		return t.waitForWarmRouter(ctx)
	}
	if t.state.WarmedAt.IsZero() && t.spec.Checks[a.Check].cacheSensitive() {
		return t.warmUp(ctx, a)
	}
	passed, err := t.analyze(ctx, a)
	if passed {
		t.state.Replacement = ReplacementChecked
		t.enterStep(t.state.Step + 1)
	}
	return err
}

func (a Analyze) validate(spec Spec, earlier []Step) error {
	switch lastWeight(earlier) {
	case 0:
		return errors.New("analyze needs an earlier setWeight above 0")
	case 100:
		return errors.New("analyze at weight 100 has no stable traffic to compare with")
	}
	if spec.Checks[a.Check].cacheSensitive() {
		if a.WarmUp.Timeout <= spec.plateauTime() {
			return fmt.Errorf("analyze.warmUp.timeout must exceed %s, the time needed to observe a plateau", spec.plateauTime())
		}
		if a.WarmUp.MinHitRatePercent == nil {
			return fmt.Errorf("analyze.warmUp.minHitRatePercent is required, because check %s has no preset with a default", a.Check)
		}
	}
	if err := a.validateSampling(spec); err != nil {
		return fmt.Errorf("analyze.%w", err)
	}
	return nil
}

func (a Analyze) validateSampling(spec Spec) error {
	if a.FailureLimit >= a.Count {
		return errors.New("failureLimit must be below count")
	}
	if sampling := spec.Window + time.Duration(a.Count-1)*a.Interval; a.Timeout <= sampling {
		return fmt.Errorf("timeout must exceed %s, the time its samples take", sampling)
	}
	return nil
}

func (a Analyze) hashed() hashedStep {
	return hashedStep{Analyze: &a}
}

func lastWeight(steps []Step) SetWeight {
	for _, step := range slices.Backward(steps) {
		if weight, ok := step.(SetWeight); ok {
			return weight
		}
	}
	return 0
}

func (t *tick) warmUp(ctx context.Context, step Analyze) error {
	timeout, minPercent := step.WarmUp.Timeout, *step.WarmUp.MinHitRatePercent
	if !t.spec.Profile.HitRate {
		t.finishWarmUp()
		t.skipWarmCache()
		return nil
	}
	deadline := t.state.StepStartedAt.Add(timeout)
	if !t.now.Before(deadline) {
		t.endWarmUpAtTimeout(timeout, t.warmUpTarget(minPercent))
		return nil
	}
	// Earlier windows would include the plateau of the previous share.
	next := t.nextSample(t.state.AckedAt.Add(t.spec.plateauTime()), step.Interval)
	if t.now.Before(next) {
		t.waitUntil(earlier(next, deadline), t.warmUpTarget(minPercent))
		return nil
	}
	hitRate, settled, err := t.settledHitRate(ctx, t.canary.subject())
	if err != nil {
		return err
	}
	stableHitRate, err := t.averageHitRate(ctx, t.stable.subject())
	if err != nil {
		return err
	}
	required := requiredHitRate(stableHitRate, minPercent)
	t.state.LastSampleAt = t.now
	if settled && hitRate < required {
		t.holdBelowStable(hitRate, required)
	}
	if !settled || hitRate < required {
		t.waitUntil(earlier(t.now.Add(step.Interval), deadline), t.warmUpTarget(minPercent))
		return nil
	}
	t.finishWarmUp()
	t.decide("CanaryWarm", fmt.Sprintf("the canary hit rate settled at %.1f%%", 100*hitRate))
	return nil
}

func (t *tick) finishWarmUp() {
	t.state.WarmedAt = t.now
	t.restartStep()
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

func (t *tick) warmUpTarget(minPercent int) string {
	if t.state.BelowStableSince.IsZero() {
		return "the canary cache to warm up"
	}
	return fmt.Sprintf("the canary hit rate to reach %d%% of stable", minPercent)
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

func (t *tick) analyze(ctx context.Context, step Analyze) (passed bool, err error) {
	deadline := t.state.StepStartedAt.Add(step.Timeout)
	if !t.now.Before(deadline) {
		t.rollBack(CauseInsufficientData, fmt.Sprintf("waited %s for %d analysis samples, got %d", step.Timeout, step.Count, t.state.Samples))
		return false, nil
	}
	comparableSince := latest(t.state.AckedAt, t.state.WarmedAt, t.state.StableSince)
	next := t.nextSample(comparableSince.Add(t.spec.Window), step.Interval)
	if t.now.Before(next) {
		target := fmt.Sprintf("analysis sample %d of %d", t.state.Samples+1, step.Count)
		if !t.state.BelowStableSince.IsZero() {
			target = t.hitRateGapTarget()
		}
		t.waitUntil(earlier(next, deadline), target)
		return false, nil
	}
	check := t.spec.Checks[step.Check]
	comparison, err := t.Metrics.Compare(ctx, t.stable.subject(), t.canary.subject(), check.signals(), t.spec.Window)
	if err != nil {
		return false, fmt.Errorf("compare versions: %w", err)
	}
	t.state.LastSampleAt = t.now
	t.recordShare(comparison)
	t.waitUntil(t.now.Add(step.Interval), "the next analysis sample")

	result, detail := evaluate(check, t.spec, t.state.layout().share(), comparison)
	if result == verdictLowHitRate {
		t.holdLowHitRate(step, comparison)
		return false, nil
	}
	hadLowTraffic := t.state.Inconclusive > 0 && t.state.BelowStableSince.IsZero()
	t.state.BelowStableSince = time.Time{}
	if result == verdictInconclusive {
		t.recordInconclusive(step, detail)
		return false, nil
	}
	if hadLowTraffic {
		t.endLowTraffic()
		return false, nil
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
		t.decide("AnalysisPassed", fmt.Sprintf("check %s passed with %d of %d samples failed", step.Check, t.state.Failures, t.state.Samples))
		return true, nil
	}
	return false, nil
}

func (t *tick) holdLowHitRate(step Analyze, comparison Comparison) {
	t.state.Inconclusive++
	t.holdBelowStable(*comparison.Canary.HitRate, t.spec.Limits.comparableHitRate(*comparison.Stable.HitRate))
	if timeout := step.WarmUp.Timeout; t.now.Sub(t.state.BelowStableSince) >= timeout {
		t.endWarmUpAtTimeout(timeout, t.hitRateGapTarget())
		return
	}
	t.waitUntil(t.now.Add(step.Interval), t.hitRateGapTarget())
}

func (t *tick) hitRateGapTarget() string {
	return fmt.Sprintf("the canary hit rate to come within %d points of stable", t.spec.Limits.HitRateGapPoints)
}

func (t *tick) recordShare(comparison Comparison) {
	share, last := t.state.layout().share(), t.state.ObservedShare
	if !canJudgeShare(t.spec.Limits, share, comparison) {
		return
	}
	t.state.ObservedShare = &comparison.ObservedShare
	reported := last != nil && shareDeviates(share, *last)
	if !reported && shareDeviates(share, comparison.ObservedShare) {
		t.warn("ShareDeviates", fmt.Sprintf("the canary got %s of the requests at a share of %s", formatShare(comparison.ObservedShare), formatShare(share)))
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

func latest(times ...time.Time) time.Time {
	return slices.MaxFunc(times, time.Time.Compare)
}

func earlier(a, b time.Time) time.Time {
	if a.Before(b) {
		return a
	}
	return b
}
