package rollout

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"time"
)

type stableDisruption struct{}

func (stableDisruption) detect(ctx context.Context, t *tick) (bool, error) {
	var started []string
	for _, pod := range t.stable.Pods {
		if !slices.Contains(t.state.StableInstances, pod.Instance) {
			started = append(started, pod.Name)
		}
	}
	if len(started) > 0 {
		if err := t.recordDisruption(ctx, started); err != nil {
			return false, err
		}
	}
	return !t.state.DisruptedAt.IsZero(), nil
}

func (t *tick) recordDisruption(ctx context.Context, started []string) error {
	if t.state.DisruptedAt.IsZero() {
		if err := t.recordStableHitRate(ctx, t.stable.Version); err != nil {
			return err
		}
		t.state.DisruptedAt = t.now
	}
	t.state.StableInstances = t.stable.instances()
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
	t.state.StableHitRate = hitRate
	return err
}

func (stableDisruption) deadline(t *tick) time.Time {
	return t.state.DisruptedAt.Add(t.spec.DisruptionTimeout)
}

func (h stableDisruption) settle(ctx context.Context, t *tick) error {
	if slices.ContainsFunc(t.stable.Pods, func(p Pod) bool { return !p.Ready }) {
		// The pod is cold once it is Ready, however long it takes to start.
		t.state.StableSince = t.now
		t.wait("stable pods to become ready")
		return nil
	}
	warm, err := t.waitForWarmCache(ctx, warmCacheWait{
		since:    t.state.StableSince,
		deadline: h.deadline(t),
		interval: idleInterval,
		target:   func() string { return "the stable cache to warm up" },
		warm:     t.stableWarmedUp,
	})
	if warm {
		t.endDisruption()
	}
	return err
}

func (stableDisruption) onTimeout(t *tick) {
	t.rollBack(CauseStableWarmUpFailed, fmt.Sprintf("the stable cache did not warm up within %s", t.spec.DisruptionTimeout))
}

func (t *tick) stableWarmedUp(ctx context.Context) (bool, error) {
	hitRate, settled, err := t.settledHitRate(ctx, t.stable)
	return settled && hitRate >= requiredHitRate(t.state.StableHitRate, t.spec.Limits.MinHitRatePercent), err
}

func (t *tick) endDisruption() {
	t.state.DisruptedAt = time.Time{}
	t.state.StableSince = t.now
	t.restartStep()
	t.decideWarm("StableWarm", "the stable cache is warm, the rollout continues")
}
