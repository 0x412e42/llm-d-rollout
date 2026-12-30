package rollout

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"time"
)

// detectRouterRestart counts a pod once it is Ready, because only then it
// routes. A standby replica that takes over is as cold as a restarted one.
func (t *tick) detectRouterRestart() {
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
		return
	}
	firstSeen := len(t.state.RouterInstances) == 0
	t.state.RouterInstances = serving
	if firstSeen {
		return
	}
	t.state.RouterRestartedAt = t.now
	t.warn("RouterRestarted", "router pods started without an index of the caches: "+strings.Join(started, ", "))
}

// waitForWarmRouter holds the current check: until the router has learned again
// which pod caches what, requests miss the cache on both versions.
func (t *tick) waitForWarmRouter(ctx context.Context) error {
	since := slices.MaxFunc([]time.Time{t.state.RouterRestartedAt, t.state.AckedAt, t.state.StableSince}, time.Time.Compare)
	deadline := since.Add(t.spec.DisruptionTimeout)
	if !t.now.Before(deadline) {
		t.rollBack(CauseRouterWarmUpFailed, fmt.Sprintf("hit rates did not settle within %s after the router restarted", t.spec.DisruptionTimeout))
		return nil
	}
	t.out.RouterCold = true
	settled, err := t.observe(ctx, since, deadline, "the hit rates to settle after the router restarted", t.hitRatesSettled)
	if settled {
		t.endRouterRestart()
	}
	return err
}

func (t *tick) hitRatesSettled(ctx context.Context) (bool, error) {
	serving := []*Revision{t.state.Canary}
	if t.state.AppliedPercent < 100 {
		serving = append(serving, t.state.Stable)
	}
	for _, revision := range serving {
		_, settled, err := t.settledHitRate(ctx, t.snapshot.Deployments[revision.Deployment].subject())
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
	t.enterStep(t.state.Step)
	t.decideWarm("RouterWarm", "the hit rates settled after the router restarted; repeating the current check")
}
