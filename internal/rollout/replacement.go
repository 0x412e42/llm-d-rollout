package rollout

import (
	"context"
	"fmt"
	"math"
	"time"

	"llm-d-rollout/internal/rollout/layout"
)

// ReplacementStage tells how far the last pod replacement is checked.
type ReplacementStage string

const (
	ReplacementChecked ReplacementStage = ""
	// ReplacementUnchecked means that no analysis has passed since the last change.
	ReplacementUnchecked ReplacementStage = "Unchecked"
	ReplacementWarmingUp ReplacementStage = "WarmingUp"
	ReplacementChecking  ReplacementStage = "Checking"
)

// moveTo makes at most one change per tick and reports true once the pods and
// the router match target.
func (t *tick) moveTo(ctx context.Context, target layout.Layout) (bool, error) {
	if t.state.Replacement == ReplacementWarmingUp || t.state.Replacement == ReplacementChecking {
		return false, t.checkReplacement(ctx)
	}
	if settled, err := t.settled(ctx); !settled || err != nil {
		return false, err
	}
	current := t.state.layout()
	next := current.Next(target, t.spec.pool().MaxPods())
	switch {
	case next == current:
		return true, nil
	case t.betweenReplacements(current, target):
		t.beginReplacementCheck()
	default:
		t.change(current, next)
	}
	return false, nil
}

func (t *tick) settled(ctx context.Context) (bool, error) {
	if ready, counts := t.podsReady(); !ready {
		t.waitForProgress(CauseProgressTimeout, counts)
		return false, nil
	}
	share := t.state.share()
	acked, err := t.Router.VerifyShare(ctx, t.state.Canary.Version, share)
	if err != nil {
		return false, fmt.Errorf("verify share: %w", err)
	}
	if !acked {
		t.waitForProgress(CauseAckTimeout, "the router to apply a canary share of "+layout.FormatShare(share))
	}
	return acked, nil
}

func (t *tick) podsReady() (ready bool, counts string) {
	return t.canary.runs(ClassCanary, t.state.CanaryReplicas) && t.stable.runs(ClassStable, t.state.StableReplicas),
		fmt.Sprintf("canary pods: %d of %d ready, stable pods: %d of %d ready",
			t.canary.ready(ClassCanary), t.state.CanaryReplicas, t.stable.ready(ClassStable), t.state.StableReplicas)
}

func (t *tick) change(current, next layout.Layout) {
	t.state.setLayout(next)
	t.state.Replacement = ReplacementUnchecked
	t.state.StepStartedAt = t.now
	switch {
	case next.Pods() != current.Pods():
		t.decide("ReplicasSet", fmt.Sprintf("scaling to %d canary and %d stable pods", next.Canary, next.Stable))
	case next.Split == layout.SplitPods:
		t.decide("SplitByPods", "the router splits traffic by Ready pods, the canary share stays at "+layout.FormatShare(next.Share()))
	default:
		t.decide("WeightSet", "setting the canary share to "+layout.FormatShare(next.Share()))
	}
}

func (t *tick) betweenReplacements(current, target layout.Layout) bool {
	return t.state.Replacement == ReplacementUnchecked &&
		current.Split == layout.SplitPods && current.Canary < target.Canary && current.Pods() == t.spec.StableReplicas
}

func (t *tick) beginReplacementCheck() {
	t.shareAcknowledged()
	t.enterReplacementStage(ReplacementWarmingUp)
	t.decide("PodReplaced", fmt.Sprintf("the canary has %d of %d pods", t.state.CanaryReplicas, t.spec.StableReplicas))
}

func (t *tick) enterReplacementStage(stage ReplacementStage) {
	t.state.Replacement = stage
	t.restartStep()
}

func (t *tick) checkReplacement(ctx context.Context) error {
	if held, err := t.waitFor(ctx, routerRestart{}, replacementWarmUp{}); held || err != nil {
		return err
	}
	passed, err := t.analyze(ctx, t.spec.Replacement.HealthCheck)
	if passed {
		t.enterReplacementStage(ReplacementChecked)
	}
	return err
}

// replacementWarmUp observes the canary as a whole: the router may send nothing
// to a cold pod while the warm ones cope, so one pod might never warm up.
type replacementWarmUp struct{}

func (replacementWarmUp) detect(_ context.Context, t *tick) (bool, error) {
	return t.state.Replacement == ReplacementWarmingUp, nil
}

func (replacementWarmUp) deadline(t *tick) time.Time {
	return t.state.StepStartedAt.Add(t.spec.Replacement.WarmUpTimeout)
}

func (h replacementWarmUp) settle(ctx context.Context, t *tick) error {
	warm, err := t.waitForWarmCache(ctx, warmCacheWait{
		since:    t.state.AckedAt,
		deadline: h.deadline(t),
		interval: idleInterval,
		target:   func() string { return "the canary cache to warm up after a replacement" },
		warm:     t.canarySettled,
	})
	if warm {
		t.enterReplacementStage(ReplacementChecking)
		t.decideWarm("ReplacementWarm", "the canary hit rate settled after a replacement")
	}
	return err
}

func (replacementWarmUp) onTimeout(t *tick) {
	t.enterReplacementStage(ReplacementChecking)
	t.warn("ReplacementNotWarm", fmt.Sprintf("the canary hit rate did not settle within %s after a replacement; continuing", t.spec.Replacement.WarmUpTimeout))
	t.out.RequeueAfter = immediately
}

func (t *tick) canarySettled(ctx context.Context) (bool, error) {
	_, settled, err := t.settledHitRate(ctx, t.canary)
	return settled, err
}

func (t *tick) shareAcknowledged() {
	t.state.AckedAt = t.now
	t.state.WarmedAt = time.Time{}
	t.state.ObservedShare = nil
}

func (s *State) layout() layout.Layout {
	current := layout.Layout{Split: s.Split, Canary: s.CanaryReplicas, Stable: s.StableReplicas}
	if s.Split == layout.SplitPercent {
		current.Percent = s.AppliedPercent
	}
	return current
}

func (s *State) share() float64 {
	return s.layout().Share()
}

func (s *State) setLayout(l layout.Layout) {
	s.Split = l.Split
	s.CanaryReplicas = l.Canary
	s.StableReplicas = l.Stable
	s.AppliedPercent = int(math.Round(100 * l.Share()))
}
