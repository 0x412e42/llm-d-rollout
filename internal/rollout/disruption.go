package rollout

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"time"
)

// holdWhileDisrupted stops the rollout while a stable pod has a cold cache,
// because the comparison would favor the canary.
func (t *tick) holdWhileDisrupted(ctx context.Context) (bool, error) {
	stable := t.snapshot.Deployments[t.state.Stable.Deployment]
	t.detectColdPods(stable)
	if t.state.DisruptedAt.IsZero() {
		return false, nil
	}
	deadline := t.state.DisruptedAt.Add(t.spec.DisruptionTimeout)
	if !t.now.Before(deadline) {
		t.rollBack("StableDisruptionTimeout", fmt.Sprintf("the restarted stable pods did not warm up within %s", t.spec.DisruptionTimeout))
		return true, nil
	}
	// Earlier windows would include the cache from before the restart.
	observable := t.state.StableSince.Add(t.spec.plateauTime())
	if t.now.Before(observable) {
		t.waitForColdPods(earlier(observable, deadline))
		return true, nil
	}
	warm, err := t.coldPodsWarmedUp(ctx, stable)
	if err != nil {
		return true, err
	}
	if !warm {
		t.waitForColdPods(earlier(t.now.Add(idleInterval), deadline))
		return true, nil
	}
	t.endDisruption()
	return true, nil
}

func (t *tick) detectColdPods(stable Deployment) {
	// A rollout started by an older controller has no known instances.
	if len(t.state.StableInstances) == 0 {
		t.state.StableInstances = stable.readyInstances()
		return
	}
	var cold, restarted []string
	var instances []Instance
	for _, pod := range stable.Pods {
		instances = append(instances, pod.Instance)
		known := slices.Contains(t.state.StableInstances, pod.Instance)
		if !known {
			restarted = append(restarted, pod.Name)
		}
		if !known || slices.Contains(t.state.ColdPods, pod.Name) {
			cold = append(cold, pod.Name)
		}
	}
	t.state.ColdPods = cold
	if len(restarted) == 0 {
		return
	}
	t.state.StableInstances = instances
	t.state.StableSince = t.now
	if t.state.DisruptedAt.IsZero() {
		t.state.DisruptedAt = t.now
	}
	t.warn("StableDisrupted", "stable pods started with a cold cache: "+strings.Join(restarted, ", "))
}

func (t *tick) coldPodsWarmedUp(ctx context.Context, stable Deployment) (bool, error) {
	if len(t.state.ColdPods) == 0 {
		return true, nil
	}
	_, settled, err := t.settledHitRate(ctx, Subject{Version: stable.Version, Pods: t.state.ColdPods})
	return settled, err
}

func (t *tick) waitForColdPods(next time.Time) {
	t.waitUntil(next, "stable pods to warm up: "+strings.Join(t.state.ColdPods, ", "))
}

func (t *tick) endDisruption() {
	t.state.StepStartedAt = t.state.StepStartedAt.Add(t.now.Sub(t.state.DisruptedAt))
	t.state.DisruptedAt = time.Time{}
	t.state.ColdPods = nil
	t.state.StableSince = t.now
	t.resetSamples()
	t.decide("StableWarm", "the stable cache is warm again, the rollout continues")
}
