package rollout

import (
	"context"
	"fmt"
	"math"
	"slices"
	"strings"
	"time"
)

func (t *tick) detectColdPods(ctx context.Context) error {
	stable := t.snapshot.Deployments[t.state.Stable.Deployment]
	// A rollout started by an older controller has no known instances.
	if len(t.state.StableInstances) == 0 {
		t.state.StableInstances = stable.readyInstances()
		return nil
	}
	var cold, restarted []string
	for _, pod := range stable.Pods {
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
		return nil
	}
	return t.recordDisruption(ctx, stable, restarted)
}

func (t *tick) recordDisruption(ctx context.Context, stable Deployment, restarted []string) error {
	if t.state.DisruptedAt.IsZero() {
		if err := t.recordStableHitRate(ctx, stable.Version); err != nil {
			return err
		}
		t.state.DisruptedAt = t.now
	}
	t.state.StableInstances = nil
	for _, pod := range stable.Pods {
		t.state.StableInstances = append(t.state.StableInstances, pod.Instance)
	}
	t.state.StableSince = t.now
	t.warn("StableDisrupted", "stable pods started with a cold cache: "+strings.Join(restarted, ", "))
	return nil
}

// recordStableHitRate keeps the hit rate from before the disruption, in case no
// warm stable pod is left to compare with.
func (t *tick) recordStableHitRate(ctx context.Context, version string) error {
	subject := Subject{Version: version}
	for _, instance := range t.state.StableInstances {
		subject.Pods = append(subject.Pods, instance.Name)
	}
	hitRate, _, err := t.averageHitRate(ctx, subject)
	t.state.StableHitRatePercent = int(math.Round(100 * hitRate))
	return err
}

// waitForWarmStable holds the rollout, because a cold stable cache makes the
// comparison favor the canary.
func (t *tick) waitForWarmStable(ctx context.Context) error {
	deadline := t.state.DisruptedAt.Add(t.spec.DisruptionTimeout)
	coldPods := strings.Join(t.state.ColdPods, ", ")
	if !t.now.Before(deadline) {
		t.rollBack(CauseStableWarmUpFailed, fmt.Sprintf("stable pods did not warm up within %s: %s", t.spec.DisruptionTimeout, coldPods))
		return nil
	}
	warm, err := t.observe(ctx, t.state.StableSince, deadline, "stable pods to warm up: "+coldPods, t.coldPodsWarmedUp)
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

func (t *tick) coldPodsWarmedUp(ctx context.Context) (bool, error) {
	if len(t.state.ColdPods) == 0 {
		return true, nil
	}
	required, err := t.requiredHitRate(ctx, t.spec.Limits.MinHitRatePercent)
	if err != nil {
		return false, err
	}
	// Each pod is checked alone, or a warm one could hide a cold one.
	for _, pod := range t.state.ColdPods {
		hitRate, settled, err := t.settledHitRate(ctx, Subject{Version: t.state.Stable.Version, Pods: []string{pod}})
		if err != nil || !settled || hitRate < required {
			return false, err
		}
	}
	return true, nil
}

// requiredHitRate is percent of the hit rate of warm stable pods, or 0 if that is
// unknown.
func (t *tick) requiredHitRate(ctx context.Context, percent int) (float64, error) {
	warm := Subject{Version: t.state.Stable.Version}
	for _, pod := range t.snapshot.Deployments[t.state.Stable.Deployment].Pods {
		if pod.Ready && !slices.Contains(t.state.ColdPods, pod.Name) {
			warm.Pods = append(warm.Pods, pod.Name)
		}
	}
	reference, known, err := t.averageHitRate(ctx, warm)
	if err != nil {
		return 0, err
	}
	if !known {
		reference = float64(t.state.StableHitRatePercent) / 100
	}
	return reference * float64(percent) / 100, nil
}

// averageHitRate is unknown when subject served too few requests.
func (t *tick) averageHitRate(ctx context.Context, subject Subject) (hitRate float64, known bool, err error) {
	if len(subject.Pods) == 0 {
		return 0, false, nil
	}
	samples, err := t.cacheSamples(ctx, subject)
	if err != nil {
		return 0, false, err
	}
	requests, hits := 0.0, 0.0
	for _, sample := range samples {
		requests += sample.Requests
		hits += sample.Requests * sample.HitRate
	}
	if requests < float64(t.spec.Limits.MinRequests) {
		return 0, false, nil
	}
	return hits / requests, true, nil
}

func (t *tick) endDisruption() {
	t.state.StepStartedAt = t.state.StepStartedAt.Add(t.now.Sub(t.state.DisruptedAt))
	t.state.DisruptedAt = time.Time{}
	t.state.ColdPods = nil
	t.state.StableSince = t.now
	t.resetSamples()
	t.decide("StableWarm", "the stable cache is warm again, the rollout continues")
}
