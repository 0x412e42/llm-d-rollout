package rollout

import (
	"context"
	"fmt"
	"time"
)

func (t *tick) rollBack(cause RollbackCause, message string) {
	t.state.Phase = PhaseRollingBack
	t.state.StepStartedAt = t.now
	t.state.Replacement = ReplacementUnchecked
	t.state.RollbackUnacknowledged = false
	t.state.PausedAt = time.Time{}
	t.state.DisruptedAt = time.Time{}
	t.state.RouterRestartedAt = time.Time{}
	t.state.Inconclusive = 0
	t.state.BelowStableSince = time.Time{}
	t.state.RollbackCause = cause
	t.state.Reason = message
	t.warn(string(cause), fmt.Sprintf("rolling back version %s: %s", t.state.Canary.Version, message))
	t.out.RequeueAfter = immediately
	if cause.Rejects() || t.state.layout().share() == 0 {
		t.restoreStable()
	}
}

// restoreStable takes all traffic from the canary at once.
func (t *tick) restoreStable() {
	t.state.StableReplicas = max(t.state.StableReplicas, t.spec.StableReplicas)
	if t.onlyCanaryServes() {
		t.makeRoomForStable()
		return
	}
	t.withdrawTraffic()
}

// makeRoomForStable lets one more stable pod start even if the cluster has no room
// beyond the pool, so a canary that must keep running cannot block stable.
func (t *tick) makeRoomForStable() {
	ready := t.snapshot.Deployments[t.state.Stable.Deployment].ready(ClassStable)
	room := t.state.StableReplicas + t.spec.Replacement.MaxSurge - ready - 1
	t.state.CanaryReplicas = min(t.state.CanaryReplicas, max(0, room))
}

// onlyCanaryServes holds the rollback: the router would answer 503 to everything
// if the canary got nothing and stable had no Ready pod.
func (t *tick) onlyCanaryServes() bool {
	return t.state.layout().share() > 0 &&
		t.snapshot.Deployments[t.state.Canary.Deployment].ready(ClassCanary) > 0 &&
		t.snapshot.Deployments[t.state.Stable.Deployment].ready(ClassStable) == 0
}

func (t *tick) withdrawTraffic() {
	t.state.Split = SplitPercent
	t.state.AppliedPercent = 0
	t.state.StepStartedAt = t.now
}

func (t *tick) rollbackOverdue() bool {
	return t.state.RollbackUnacknowledged || t.now.Sub(t.state.StepStartedAt) >= rollbackAckTimeout
}

func (t *tick) finishRollback(ctx context.Context) error {
	switch {
	case t.state.CanaryReplicas == 0:
		t.endRollback()
		return nil
	case t.state.layout().share() == 0:
		return t.removeCanary(ctx)
	case !t.state.RollbackCause.Rejects():
		return t.returnPods(ctx)
	case t.onlyCanaryServes():
		t.wait("a stable pod to become ready, because only the canary can serve")
		return nil
	default:
		t.withdrawTraffic()
		t.decide("TrafficWithdrawn", "stable serves again; the canary gets no more traffic")
		return nil
	}
}

// returnPods undoes the replacements one change at a time: the canary is not
// known to be bad, and the stable pods left could not take all traffic.
func (t *tick) returnPods(ctx context.Context) error {
	if t.state.Replacement == ReplacementUnchecked {
		t.waitForReturnedPods()
		return nil
	}
	current := t.state.layout()
	if confirmed, err := t.confirmShare(ctx, current.share()); !confirmed {
		return err
	}
	t.change(current, current.next(t.spec.layoutFor(0), t.spec.maxPods()))
	return nil
}

func (t *tick) waitForReturnedPods() {
	ready, counts := t.podsReady()
	canaryGone := t.snapshot.Deployments[t.state.Canary.Deployment].ready(ClassCanary) == 0
	switch {
	case ready:
		// The timeout of the router starts once the pods are Ready.
		t.enterReplacementStage(ReplacementChecking)
		t.out.RequeueAfter = immediately
	case canaryGone || t.now.Sub(t.state.StepStartedAt) > t.spec.ProgressTimeout:
		t.restoreStable()
		t.wait("stable to take over from the canary; " + counts)
	default:
		t.wait(counts)
	}
}

// confirmShare gives up on the router after a timeout, for the whole rollback.
func (t *tick) confirmShare(ctx context.Context, share float64) (bool, error) {
	acked, err := t.Router.VerifyShare(ctx, t.state.Canary.Version, share)
	switch {
	case acked:
		return true, nil
	case t.rollbackOverdue():
		t.reportUnacknowledged()
		return true, nil
	case err != nil:
		return false, fmt.Errorf("verify rollback: %w", err)
	default:
		t.wait("the router to apply a canary share of " + formatShare(share))
		return false, nil
	}
}

func (t *tick) reportUnacknowledged() {
	if t.state.RollbackUnacknowledged {
		return
	}
	t.state.RollbackUnacknowledged = true
	t.warn("RollbackNotAcknowledged", fmt.Sprintf("the router did not confirm the share of version %s within %s; the rollback continues without it",
		t.state.Canary.Version, rollbackAckTimeout))
}

func (t *tick) removeCanary(ctx context.Context) error {
	if confirmed, err := t.confirmShare(ctx, 0); !confirmed {
		return err
	}
	if t.state.RollbackUnacknowledged && t.stableStillGrows() {
		t.makeRoomForStable()
		if t.state.CanaryReplicas > 0 {
			t.wait("stable pods to become ready, because the router may still send traffic to the canary")
			return nil
		}
	}
	t.state.CanaryReplicas = 0
	t.state.StableReplicas = max(t.state.StableReplicas, t.spec.StableReplicas)
	t.out.RequeueAfter = immediately
	return nil
}

func (t *tick) stableStillGrows() bool {
	ready := t.snapshot.Deployments[t.state.Stable.Deployment].ready(ClassStable)
	return ready < t.state.StableReplicas && t.now.Sub(t.state.StepStartedAt) < t.spec.ProgressTimeout
}

func (t *tick) endRollback() {
	t.state.Phase = PhaseRolledBack
	if t.state.RollbackCause.Rejects() {
		t.state.Rejected = t.state.Canary
	}
	t.warn("RolledBack", fmt.Sprintf("version %s is scaled to zero", t.state.Canary.Version))
	t.out.RequeueAfter = immediately
}
