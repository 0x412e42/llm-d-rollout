package rollout

import (
	"context"
	"fmt"
	"slices"

	"llm-d-rollout/internal/rollout/layout"
)

func (t *tick) promote(ctx context.Context) error {
	done, err := t.moveTo(ctx, t.spec.pool().LayoutFor(100))
	if !done || err != nil {
		return err
	}
	t.state.Phase = PhaseSwitching
	t.state.Previous = t.state.Stable
	t.state.Stable = t.state.Canary
	t.state.Canary = nil
	t.resolve()
	t.state.setLayout(layout.Layout{Split: layout.SplitPercent, Stable: t.state.CanaryReplicas})
	t.state.ObservedShare = nil
	t.decide("TrafficSwitched", fmt.Sprintf("%s becomes stable", t.state.Stable))
	return nil
}

func (t *tick) switchTraffic(ctx context.Context) error {
	acked, err := t.Router.VerifyShare(ctx, t.state.Stable.Version, 1)
	if err != nil {
		return fmt.Errorf("verify switch: %w", err)
	}
	if !acked {
		t.wait("the router to send all traffic to the new version")
		return nil
	}
	previous := *t.state.Previous
	t.state = State{
		Phase:   PhaseStable,
		Stable:  t.state.Stable,
		History: slices.Insert(t.state.History, 0, previous),
	}
	t.decide("Promoted", fmt.Sprintf("%s replaced %s", t.state.Stable, &previous))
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
