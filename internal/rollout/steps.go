package rollout

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"time"

	"llm-d-rollout/internal/rollout/field"
	"llm-d-rollout/internal/rollout/judge"
	"llm-d-rollout/internal/rollout/layout"
)

type Step interface {
	run(ctx context.Context, t *tick) error
	validate(checks Checks, window time.Duration, earlier []Step) error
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
	done, err := t.moveTo(ctx, t.spec.pool().LayoutFor(int(w)))
	if !done || err != nil {
		return err
	}
	t.shareAcknowledged()
	t.enterStep(t.state.Step + 1)
	t.decide("WeightAcknowledged", "the router applies a canary share of "+layout.FormatShare(t.state.share()))
	return nil
}

func (w SetWeight) validate(Checks, time.Duration, []Step) error {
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

func (p Pause) validate(Checks, time.Duration, []Step) error {
	return nil
}

func (p Pause) hashed() hashedStep {
	return hashedStep{Pause: new(time.Duration(p))}
}

func (a Analyze) run(ctx context.Context, t *tick) error {
	if held, err := t.waitFor(ctx, routerRestart{}, canaryWarmUp{a}); held || err != nil {
		return err
	}
	passed, err := t.analyze(ctx, a)
	if passed {
		t.state.Replacement = ReplacementChecked
		t.enterStep(t.state.Step + 1)
	}
	return err
}

func (a Analyze) validate(checks Checks, window time.Duration, earlier []Step) error {
	var problems []error
	switch lastWeight(earlier) {
	case 0:
		problems = append(problems, errors.New("analyze needs an earlier setWeight above 0"))
	case 100:
		problems = append(problems, errors.New("analyze at weight 100 has no stable traffic to compare with"))
	}
	if checks[a.Check].CacheSensitive() {
		problems = append(problems, field.Prefix("analyze.warmUp.", a.WarmUp.validate(a.Check, window)))
	}
	problems = append(problems, field.Prefix("analyze.", a.validateTimeout(window)))
	return errors.Join(problems...)
}

func (w WarmUp) validate(check string, window time.Duration) error {
	var missing error
	if w.MinHitRatePercent == nil {
		missing = fmt.Errorf("minHitRatePercent is required, because check %s has no preset with a default", check)
	}
	return errors.Join(exceedsPlateau("timeout", w.Timeout, window), missing)
}

func (a Analyze) validateTimeout(window time.Duration) error {
	if sampling := window + time.Duration(a.Count-1)*a.Interval; a.Timeout <= sampling {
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

func (t *tick) analyze(ctx context.Context, step Analyze) (passed bool, err error) {
	timeout := lowTraffic{step: step}
	if t.timedOut(timeout) {
		return false, nil
	}
	comparableSince := latest(t.state.AckedAt, t.state.WarmedAt, t.state.StableSince)
	next := t.nextSample(comparableSince.Add(t.spec.Window), step.Interval)
	if t.now.Before(next) {
		target := fmt.Sprintf("analysis sample %d of %d", t.state.Samples+1, step.Count)
		if !t.state.BelowStableSince.IsZero() {
			target = t.hitRateGapTarget()
		}
		t.waitUntil(earlier(next, timeout.deadline(t)), target)
		return false, nil
	}
	check := t.spec.Checks[step.Check]
	comparison, err := t.Metrics.Compare(ctx, t.stable.subject(), t.canary.subject(), check.Signals(), t.spec.Window)
	if err != nil {
		return false, fmt.Errorf("compare versions: %w", err)
	}
	t.state.LastSampleAt = t.now
	t.recordShare(comparison)
	t.waitUntil(t.now.Add(step.Interval), "the next analysis sample")

	result, detail := judge.Evaluate(check, t.spec.Limits, t.spec.Profile.HitRate, t.state.share(), comparison)
	hadLowTraffic := t.state.Inconclusive > 0 && t.state.BelowStableSince.IsZero()
	held, err := t.waitFor(ctx,
		lowHitRate{step: step, result: result, comparison: comparison},
		lowTraffic{step: step, result: result, detail: detail, began: hadLowTraffic})
	if held || err != nil {
		return false, err
	}
	t.state.Inconclusive = 0
	t.state.Samples++
	if result == judge.Fail {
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

func (t *tick) recordShare(comparison judge.Comparison) {
	share, last := t.state.share(), t.state.ObservedShare
	if !judge.CanJudgeShare(t.spec.Limits, share, comparison) {
		return
	}
	t.state.ObservedShare = &comparison.ObservedShare
	reported := last != nil && judge.ShareDeviates(share, *last)
	if !reported && judge.ShareDeviates(share, comparison.ObservedShare) {
		t.warn("ShareDeviates", fmt.Sprintf("the canary got %s of the requests at a share of %s", layout.FormatShare(comparison.ObservedShare), layout.FormatShare(share)))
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
