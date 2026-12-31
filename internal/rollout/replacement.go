package rollout

import (
	"context"
	"fmt"
	"math"
	"time"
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
func (t *tick) moveTo(ctx context.Context, target layout) (bool, error) {
	if t.state.Replacement == ReplacementWarmingUp || t.state.Replacement == ReplacementChecking {
		return false, t.checkReplacement(ctx)
	}
	if settled, err := t.settled(ctx); !settled || err != nil {
		return false, err
	}
	current := t.state.layout()
	next := current.next(target, t.spec.maxPods())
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
	share := t.state.layout().share()
	acked, err := t.Router.VerifyShare(ctx, t.state.Canary.Version, share)
	if err != nil {
		return false, fmt.Errorf("verify share: %w", err)
	}
	if !acked {
		t.waitForProgress(CauseAckTimeout, "the router to apply a canary share of "+formatShare(share))
	}
	return acked, nil
}

func (t *tick) podsReady() (ready bool, counts string) {
	canary := t.snapshot.Deployments[t.state.Canary.Deployment]
	stable := t.snapshot.Deployments[t.state.Stable.Deployment]
	return canary.runs(ClassCanary, t.state.CanaryReplicas) && stable.runs(ClassStable, t.state.StableReplicas),
		fmt.Sprintf("canary pods: %d of %d ready, stable pods: %d of %d ready",
			canary.ready(ClassCanary), t.state.CanaryReplicas, stable.ready(ClassStable), t.state.StableReplicas)
}

func (t *tick) change(current, next layout) {
	t.state.setLayout(next)
	t.state.Replacement = ReplacementUnchecked
	t.state.StepStartedAt = t.now
	switch {
	case next.pods() != current.pods():
		t.decide("ReplicasSet", fmt.Sprintf("scaling to %d canary and %d stable pods", next.canary, next.stable))
	case next.split == SplitPods:
		t.decide("SplitByPods", "the router splits traffic by Ready pods, the canary share stays at "+formatShare(next.share()))
	default:
		t.decide("WeightSet", "setting the canary share to "+formatShare(next.share()))
	}
}

func (t *tick) betweenReplacements(current, target layout) bool {
	return t.state.Replacement == ReplacementUnchecked &&
		current.split == SplitPods && current.canary < target.canary && current.pods() == t.spec.StableReplicas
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
	if !t.state.RouterRestartedAt.IsZero() {
		return t.waitForWarmRouter(ctx)
	}
	if t.state.Replacement == ReplacementWarmingUp {
		return t.warmUpReplacement(ctx)
	}
	passed, err := t.analyze(ctx, t.spec.Replacement.HealthCheck)
	if passed {
		t.enterReplacementStage(ReplacementChecked)
	}
	return err
}

// warmUpReplacement observes the canary as a whole: the router may send nothing
// to a cold pod while the warm ones cope, so one pod might never warm up.
func (t *tick) warmUpReplacement(ctx context.Context) error {
	timeout := t.spec.Replacement.WarmUpTimeout
	deadline := t.state.StepStartedAt.Add(timeout)
	if !t.now.Before(deadline) {
		t.enterReplacementStage(ReplacementChecking)
		t.warn("ReplacementNotWarm", fmt.Sprintf("the canary hit rate did not settle within %s after a replacement; continuing", timeout))
		t.out.RequeueAfter = immediately
		return nil
	}
	warm, err := t.observe(ctx, t.state.AckedAt, deadline, "the canary cache to warm up after a replacement", t.canarySettled)
	if warm {
		t.enterReplacementStage(ReplacementChecking)
		t.decideWarm("ReplacementWarm", "the canary hit rate settled after a replacement")
	}
	return err
}

func (t *tick) canarySettled(ctx context.Context) (bool, error) {
	_, settled, err := t.settledHitRate(ctx, t.snapshot.Deployments[t.state.Canary.Deployment].subject())
	return settled, err
}

func (t *tick) shareAcknowledged() {
	t.state.AckedAt = t.now
	t.state.WarmedAt = time.Time{}
	t.state.ObservedShare = nil
}

func (s *State) layout() layout {
	current := layout{split: s.Split, canary: s.CanaryReplicas, stable: s.StableReplicas}
	if s.Split == SplitPercent {
		current.percent = s.AppliedPercent
	}
	return current
}

func (s *State) setLayout(l layout) {
	s.Split = l.split
	s.CanaryReplicas = l.canary
	s.StableReplicas = l.stable
	s.AppliedPercent = int(math.Round(100 * l.share()))
}
