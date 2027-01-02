package rollout

import (
	"context"
	"fmt"
	"time"
)

type canaryWarmUp struct{ step Analyze }

func (h canaryWarmUp) detect(_ context.Context, t *tick) (bool, error) {
	return t.state.WarmedAt.IsZero() && t.spec.Checks[h.step.Check].cacheSensitive(), nil
}

func (h canaryWarmUp) deadline(t *tick) time.Time {
	return t.state.StepStartedAt.Add(h.step.WarmUp.Timeout)
}

func (h canaryWarmUp) settle(ctx context.Context, t *tick) error {
	var hitRate float64
	warm, err := t.waitForWarmCache(ctx, warmCacheWait{
		since:           t.state.AckedAt,
		deadline:        h.deadline(t),
		interval:        h.step.Interval,
		oncePerInterval: true,
		target:          func() string { return h.target(t) },
		warm: func(ctx context.Context) (warm bool, err error) {
			hitRate, warm, err = t.canaryWarmedUp(ctx, *h.step.WarmUp.MinHitRatePercent)
			return warm, err
		},
	})
	if warm {
		t.endCanaryWarmUp(hitRate)
	}
	return err
}

// onTimeout does not blame the canary if there was no hit rate to wait for.
func (h canaryWarmUp) onTimeout(t *tick) {
	if !t.spec.Profile.HitRate {
		t.endCanaryWarmUp(0)
		return
	}
	t.rollBackCold(h.step.WarmUp.Timeout, h.target(t))
}

func (h canaryWarmUp) target(t *tick) string {
	if t.state.BelowStableSince.IsZero() {
		return "the canary cache to warm up"
	}
	return fmt.Sprintf("the canary hit rate to reach %d%% of stable", *h.step.WarmUp.MinHitRatePercent)
}

func (t *tick) canaryWarmedUp(ctx context.Context, minPercent int) (hitRate float64, warm bool, err error) {
	hitRate, settled, err := t.settledHitRate(ctx, t.canary)
	if err != nil {
		return 0, false, err
	}
	stableHitRate, err := t.averageHitRate(ctx, t.stable.subject())
	if err != nil {
		return 0, false, err
	}
	required := requiredHitRate(stableHitRate, minPercent)
	if settled && hitRate < required {
		t.holdBelowStable(hitRate, required)
	}
	return hitRate, settled && hitRate >= required, nil
}

func (t *tick) endCanaryWarmUp(hitRate float64) {
	t.state.WarmedAt = t.now
	t.restartStep()
	t.decideWarm("CanaryWarm", fmt.Sprintf("the canary hit rate settled at %.1f%%", 100*hitRate))
}

func (t *tick) holdBelowStable(hitRate, required float64) {
	if !t.state.BelowStableSince.IsZero() {
		return
	}
	t.state.BelowStableSince = t.now
	t.warn("CanaryBelowStableHitRate", fmt.Sprintf("the canary hit rate is %.1f%%, at least %.1f%% is required",
		100*hitRate, 100*required))
}

func (t *tick) rollBackCold(timeout time.Duration, target string) {
	t.rollBack(CauseWarmUpTimeout, fmt.Sprintf("waited %s for %s", timeout, target))
}
