package rollout

import (
	"context"
	"fmt"
	"math"
	"slices"
	"strings"
	"time"
)

func (t *tick) detectDisruption(ctx context.Context) error {
	stable := t.snapshot.Deployments[t.state.Stable.Deployment]
	var started []string
	for _, pod := range stable.Pods {
		if !slices.Contains(t.state.StableInstances, pod.Instance) {
			started = append(started, pod.Name)
		}
	}
	if len(started) == 0 {
		return nil
	}
	return t.recordDisruption(ctx, stable, started)
}

func (t *tick) recordDisruption(ctx context.Context, stable Deployment, started []string) error {
	if t.state.DisruptedAt.IsZero() {
		if err := t.recordStableHitRate(ctx, stable.Version); err != nil {
			return err
		}
		t.state.DisruptedAt = t.now
	}
	t.state.StableInstances = stable.instances()
	t.state.StableSince = t.now
	t.warn("StableDisrupted", "stable pods started with a cold cache: "+strings.Join(started, ", "))
	return nil
}

func (t *tick) recordStableHitRate(ctx context.Context, version string) error {
	subject := Subject{Version: version}
	for _, instance := range t.state.StableInstances {
		subject.Pods = append(subject.Pods, instance.Name)
	}
	hitRate, err := t.averageHitRate(ctx, subject)
	t.state.StableHitRatePercent = int(math.Round(100 * hitRate))
	return err
}

// waitForWarmStable holds the rollout, because a cold stable cache makes the
// comparison favor the canary.
func (t *tick) waitForWarmStable(ctx context.Context) error {
	deadline := t.state.DisruptedAt.Add(t.spec.DisruptionTimeout)
	if !t.now.Before(deadline) {
		t.rollBack(CauseStableWarmUpFailed, fmt.Sprintf("the stable cache did not warm up within %s", t.spec.DisruptionTimeout))
		return nil
	}
	stable := t.snapshot.Deployments[t.state.Stable.Deployment]
	if slices.ContainsFunc(stable.Pods, func(p Pod) bool { return !p.Ready }) {
		// The pod is cold once it is Ready, however long it takes to start.
		t.state.StableSince = t.now
		t.wait("stable pods to become ready")
		return nil
	}
	warm, err := t.observe(ctx, t.state.StableSince, deadline, "the stable cache to warm up", t.stableWarmedUp)
	if warm {
		t.endDisruption()
	}
	return err
}

// observe schedules the next look until warm holds. Windows that began before
// since would include the cache from before the restart.
func (t *tick) observe(ctx context.Context, since, deadline time.Time, target string, warm func(context.Context) (bool, error)) (bool, error) {
	if observable := since.Add(t.spec.plateauTime()); t.now.Before(observable) {
		t.waitUntil(earlier(observable, deadline), target)
		return false, nil
	}
	done, err := warm(ctx)
	if err != nil {
		return false, err
	}
	if !done {
		t.waitUntil(earlier(t.now.Add(idleInterval), deadline), target)
	}
	return done, nil
}

func (t *tick) stableWarmedUp(ctx context.Context) (bool, error) {
	stable := t.snapshot.Deployments[t.state.Stable.Deployment]
	hitRate, settled, err := t.settledHitRate(ctx, stable.subject())
	required := float64(t.state.StableHitRatePercent*t.spec.Limits.MinHitRatePercent) / 100 / 100
	return settled && hitRate >= required, err
}

func (t *tick) averageHitRate(ctx context.Context, subject Subject) (float64, error) {
	samples, err := t.cacheSamples(ctx, subject)
	if err != nil {
		return 0, err
	}
	requests, hits := 0.0, 0.0
	for _, sample := range samples {
		requests += sample.Requests
		hits += sample.Requests * sample.HitRate
	}
	if requests < float64(t.spec.Limits.MinRequests) {
		return 0, nil
	}
	return hits / requests, nil
}

func (t *tick) endDisruption() {
	t.state.StepStartedAt = t.state.StepStartedAt.Add(t.now.Sub(t.state.DisruptedAt))
	t.state.DisruptedAt = time.Time{}
	t.state.StableSince = t.now
	t.resetSamples()
	t.decide("StableWarm", "the stable cache is warm, the rollout continues")
}
