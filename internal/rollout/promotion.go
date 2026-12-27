package rollout

import (
	"context"
	"fmt"
	"slices"
	"strings"
)

// scaleUp runs before the switch: the canary may still have the replicas of a
// small share and would not survive taking all traffic.
func (t *tick) scaleUp(ctx context.Context) error {
	canary := t.snapshot.Deployments[t.state.Canary.Deployment]
	if err := t.Workload.Scale(ctx, canary.Name, t.spec.StableReplicas); err != nil {
		return fmt.Errorf("scale up canary: %w", err)
	}
	if ready := canary.ready(ClassCanary); ready < t.spec.StableReplicas {
		t.waitForProgress(fmt.Sprintf("canary pods: %d of %d ready", ready, t.spec.StableReplicas))
		return nil
	}
	if err := t.warnAboutColdPods(ctx, canary); err != nil {
		return err
	}
	t.state.Phase = PhaseSwitching
	t.state.Previous = t.state.Stable
	t.state.Stable = t.state.Canary
	t.state.Canary = nil
	t.state.AppliedPercent = 0
	t.state.ObservedShare = nil
	t.decide("TrafficSwitched", fmt.Sprintf("version %s becomes stable", t.state.Stable.Version))
	return nil
}

func (t *tick) warnAboutColdPods(ctx context.Context, canary Deployment) error {
	var cold []string
	for _, pod := range canary.Pods {
		_, known, err := t.averageHitRate(ctx, Subject{Version: canary.Version, Pods: []string{pod.Name}})
		if err != nil {
			return err
		}
		if !known {
			cold = append(cold, pod.Name)
		}
	}
	if len(cold) > 0 {
		t.warn("ColdPodsPromoted", fmt.Sprintf("%d of %d canary pods served fewer than %d requests in the last %s, their cache may be cold: %s",
			len(cold), len(canary.Pods), t.spec.Limits.MinRequests, t.spec.plateauTime(), strings.Join(cold, ", ")))
	}
	return nil
}

func (t *tick) switchTraffic(ctx context.Context) error {
	acked, err := t.Router.VerifyShare(ctx, t.state.Previous.Version, 0)
	if err != nil {
		return fmt.Errorf("verify switch: %w", err)
	}
	if !acked {
		t.wait("the router to stop sending traffic to the previous version")
		return nil
	}
	t.state.Phase = PhaseDraining
	t.state.SwitchedAt = t.now
	t.out.RequeueAfter = immediately
	return nil
}

func (t *tick) drain(ctx context.Context) error {
	if end := t.state.SwitchedAt.Add(t.spec.ScaleDownDelay); t.now.Before(end) {
		t.waitUntil(end, "the scale-down delay")
		return nil
	}
	previous := *t.state.Previous
	if err := t.Workload.Scale(ctx, previous.Deployment, 0); err != nil {
		return fmt.Errorf("scale down previous version: %w", err)
	}
	t.state = State{
		Phase:   PhaseStable,
		Stable:  t.state.Stable,
		History: slices.Insert(t.state.History, 0, previous),
	}
	t.decide("Promoted", fmt.Sprintf("version %s replaced %s", t.state.Stable.Version, previous.Version))
	return nil
}

func (t *tick) pruneHistory(ctx context.Context) error {
	if t.spec.KeepHistory == nil {
		return nil
	}
	for len(t.state.History) > *t.spec.KeepHistory {
		last := len(t.state.History) - 1
		retired := t.state.History[last]
		deployment, exists := t.snapshot.Deployments[retired.Deployment]
		reused := retired.Deployment == t.spec.CanaryDeployment || deployment.Version != retired.Version
		if exists && !reused {
			if deployment.Replicas > 0 {
				return nil
			}
			if err := t.Workload.Delete(ctx, retired.Deployment); err != nil {
				return fmt.Errorf("delete retired Deployment %s: %w", retired.Deployment, err)
			}
			t.out.Events = append(t.out.Events, Event{Reason: "HistoryPruned", Message: "deleted retired Deployment " + retired.Deployment})
		}
		t.state.History = t.state.History[:last]
	}
	return nil
}
