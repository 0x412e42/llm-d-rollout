package rollout

import (
	"context"
	"fmt"
	"time"
)

func (t *tick) rollBack(cause RollbackCause, message string) {
	t.state.Phase = PhaseRollingBack
	t.state.StepStartedAt = t.now
	t.state.Replacement = ReplacementChecked
	t.state.PausedAt = time.Time{}
	t.state.DisruptedAt = time.Time{}
	t.state.RouterRestartedAt = time.Time{}
	t.state.Inconclusive = 0
	t.state.BelowStableSince = time.Time{}
	t.state.RollbackCause = cause
	t.state.Reason = message
	t.warn(string(cause), fmt.Sprintf("rolling back version %s: %s", t.state.Canary.Version, message))
	t.out.RequeueAfter = immediately
	t.restoreStable()
}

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
	return t.now.Sub(t.state.StepStartedAt) >= rollbackAckTimeout
}

func (t *tick) finishRollback(ctx context.Context) error {
	switch {
	case t.state.CanaryReplicas == 0:
		t.endRollback()
		return nil
	case t.onlyCanaryServes():
		t.wait("a stable pod to become ready, because only the canary can serve")
		return nil
	case t.state.layout().share() > 0:
		t.withdrawTraffic()
		t.decide("TrafficWithdrawn", "stable serves again; the canary gets no more traffic")
		return nil
	}
	acked, err := t.Router.VerifyShare(ctx, t.state.Canary.Version, 0)
	if !acked && !t.rollbackOverdue() {
		if err != nil {
			return fmt.Errorf("verify rollback: %w", err)
		}
		t.wait("the router to stop sending traffic to the canary")
		return nil
	}
	if !acked && t.stableStillGrows() {
		t.makeRoomForStable()
		if t.state.CanaryReplicas > 0 {
			t.wait("stable pods to become ready, because the router may still send traffic to the canary")
			return nil
		}
	}
	if !acked {
		t.warn("RollbackNotAcknowledged", fmt.Sprintf("the router did not confirm within %s that version %s gets no traffic; scaling it to zero anyway",
			rollbackAckTimeout, t.state.Canary.Version))
	}
	t.state.CanaryReplicas = 0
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
