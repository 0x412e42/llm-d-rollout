package rollout

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"time"
)

// routerRestart holds the current check: until the router has learned again which
// pod caches what, requests miss the cache on both versions.
type routerRestart struct{}

func (routerRestart) detect(_ context.Context, t *tick) (bool, error) {
	if started := t.startedRouterPods(); len(started) > 0 {
		t.state.RouterRestartedAt = t.now
		t.warn("RouterRestarted", "router pods started without an index of the caches: "+strings.Join(started, ", "))
	}
	return !t.state.RouterRestartedAt.IsZero(), nil
}

func (t *tick) startedRouterPods() []string {
	var serving []Instance
	var started []string
	for _, pod := range t.snapshot.Router {
		known := slices.Contains(t.state.RouterInstances, pod.Instance)
		if !known && !pod.Ready {
			continue
		}
		serving = append(serving, pod.Instance)
		if !known {
			started = append(started, pod.Name)
		}
	}
	if len(started) == 0 {
		return nil
	}
	firstSeen := len(t.state.RouterInstances) == 0
	t.state.RouterInstances = serving
	if firstSeen {
		return nil
	}
	return started
}

func (routerRestart) since(t *tick) time.Time {
	return latest(t.state.RouterRestartedAt, t.state.AckedAt, t.state.StableSince)
}

func (h routerRestart) deadline(t *tick) time.Time {
	return h.since(t).Add(t.spec.DisruptionTimeout)
}

func (h routerRestart) settle(ctx context.Context, t *tick) error {
	t.out.RouterCold = true
	settled, err := t.waitForWarmCache(ctx, warmCacheWait{
		since:    h.since(t),
		deadline: h.deadline(t),
		interval: idleInterval,
		target:   func() string { return "the hit rates to settle after the router restarted" },
		warm:     t.hitRatesSettled,
	})
	if settled {
		t.endRouterRestart()
	}
	return err
}

func (routerRestart) onTimeout(t *tick) {
	t.rollBack(CauseRouterWarmUpFailed, fmt.Sprintf("hit rates did not settle within %s after the router restarted", t.spec.DisruptionTimeout))
}

func (t *tick) hitRatesSettled(ctx context.Context) (bool, error) {
	for _, deployment := range []Deployment{t.canary, t.stable} {
		_, settled, err := t.settledHitRate(ctx, deployment)
		if err != nil || !settled {
			return false, err
		}
	}
	return true, nil
}

func (t *tick) endRouterRestart() {
	t.out.RouterCold = false
	t.state.RouterRestartedAt = time.Time{}
	t.state.StableSince = t.now
	t.restartStep()
	t.decideWarm("RouterWarm", "the hit rates settled after the router restarted; repeating the current check")
}
