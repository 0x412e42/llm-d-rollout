package rollout

import (
	"fmt"
	"slices"
	"testing"
	"time"
)

func TestRouterRestartRepeatsTheCheckOnceHitRatesSettle(t *testing.T) {
	tests := map[string]func(*pool){
		"container_restarted": (*pool).restartRouter,
		"pod_replaced": func(p *pool) {
			p.router = []Pod{{Instance: Instance{Name: "epp-2", UID: "epp-2"}, Ready: true}}
			p.routerColdSince = p.now
		},
		"standby_took_over": func(p *pool) {
			p.router = append(p.router, Pod{Instance: Instance{Name: "epp-2", UID: "epp-2"}, Ready: true})
			p.routerColdSince = p.now
		},
	}
	for name, restart := range tests {
		t.Run(name, func(t *testing.T) {
			r := &run{pool: newPool(t), spec: testSpec()}
			r.until(func(s State) bool { return s.Step == 3 && s.Samples == 1 })
			restartedAt := r.pool.now
			restart(r.pool)
			r.until(func(s State) bool { return !s.RouterRestartedAt.IsZero() })
			if !r.last.RouterCold {
				t.Error("the hold is not reported")
			}
			r.until(func(State) bool { return slices.Contains(r.events, "RouterWarm") })
			if r.last.RouterCold {
				t.Error("the hold is still reported after it ended")
			}
			warmAt := r.pool.now
			if held := warmAt.Sub(restartedAt); held < warmUpTime {
				t.Errorf("held for %s, but the hit rates settle after %s", held, warmUpTime)
			}
			if r.state.Step != 3 || r.state.Samples != 0 || !r.state.RouterRestartedAt.IsZero() {
				t.Errorf("state after the hold = %+v, want step 3 without samples", r.state)
			}
			r.until(func(s State) bool { return s.Samples == 1 })
			if sampled := r.state.LastSampleAt.Sub(warmAt); sampled < r.spec.Window {
				t.Errorf("first sample %s after the hold covers the cold index", sampled)
			}
			r.until(promoted)
			if n := countOf(r.events, "RouterRestarted"); n != 1 || slices.Contains(r.events, "AnalysisSampleFailed") {
				t.Errorf("events = %v, want one RouterRestarted and no failed sample", r.events)
			}
		})
	}
}

func TestAnotherRouterRestartStartsTheHoldAgain(t *testing.T) {
	r := &run{pool: newPool(t), spec: testSpec()}
	r.until(func(s State) bool { return s.Step == 3 })
	r.pool.restartRouter()
	r.until(func(s State) bool { return !s.RouterRestartedAt.IsZero() })
	r.pool.now = r.pool.now.Add(warmUpTime)
	r.pool.restartRouter()
	second := r.pool.now
	r.until(func(s State) bool { return s.RouterRestartedAt.Equal(second) })
	r.until(func(State) bool { return slices.Contains(r.events, "RouterWarm") })
	if held := r.pool.now.Sub(second); held < warmUpTime {
		t.Errorf("held for %s after the second restart, want at least %s", held, warmUpTime)
	}
	r.until(promoted)
	if n := countOf(r.events, "RouterRestarted"); n != 2 {
		t.Errorf("%d RouterRestarted events, want 2", n)
	}
}

func TestRouterRestartIsHandledInEveryStep(t *testing.T) {
	for step := range testSpec().Steps {
		t.Run(fmt.Sprintf("step_%d", step), func(t *testing.T) {
			r := &run{pool: newPool(t), spec: testSpec()}
			r.until(func(s State) bool { return s.Phase == PhaseProgressing && s.Step == step })
			r.pool.restartRouter()
			r.until(func(s State) bool { return promoted(s) || s.Phase == PhaseRolledBack })
			if !promoted(r.state) || !slices.Contains(r.events, "RouterWarm") || slices.Contains(r.events, "AnalysisSampleFailed") {
				t.Errorf("phase = %s, events %v; want promoted after RouterWarm without failed samples", r.state.Phase, r.events)
			}
		})
	}
}

func TestRouterRestartWithoutStableTraffic(t *testing.T) {
	r := &run{pool: newPool(t), spec: testSpec()}
	r.spec.Steps = []Step{
		{SetWeight: &SetWeight{Percent: 100, CanaryReplicas: 3}},
		{WarmUp: &WarmUp{Interval: 15 * time.Second, Timeout: 15 * time.Minute, MinHitRatePercent: 80}},
	}
	r.until(func(s State) bool { return s.Step == 1 })
	r.pool.restartRouter()
	r.until(func(s State) bool { return promoted(s) || s.Phase == PhaseRolledBack })
	if !promoted(r.state) {
		t.Errorf("phase = %s, reason %q, want promoted", r.state.Phase, r.state.Reason)
	}
}

func TestUnreadyRouterPodsAreNoRestart(t *testing.T) {
	r := &run{pool: newPool(t), spec: testSpec()}
	r.until(func(s State) bool { return s.Step == 3 })
	r.pool.router = append(r.pool.router, Pod{Instance: Instance{Name: "standby", UID: "standby"}})
	r.pool.router[0].Ready = false
	r.tick()
	r.pool.router[0].Ready = true
	r.until(promoted)
	if slices.Contains(r.events, "RouterRestarted") {
		t.Error("a standby replica or a failed readiness probe counts as a restart")
	}
}

func TestHitRatesThatNeverSettleAfterARouterRestartRollBack(t *testing.T) {
	r := &run{pool: newPool(t), spec: testSpec()}
	r.until(func(s State) bool { return s.Step == 3 })
	r.pool.requests = 1
	r.pool.restartRouter()
	restartedAt := r.pool.now
	r.until(inPhase(PhaseRolledBack))
	if held := r.pool.now.Sub(restartedAt); held < r.spec.DisruptionTimeout {
		t.Errorf("rolled back after %s, want %s", held, r.spec.DisruptionTimeout)
	}
	r.pool.requests = 100
	assertRetriedOnlyByHand(t, r, CauseRouterWarmUpFailed)
}

func TestPauseStopsTheRouterTimeout(t *testing.T) {
	r := &run{pool: newPool(t), spec: testSpec()}
	r.until(func(s State) bool { return s.Step == 3 })
	r.pool.restartRouter()
	r.until(func(s State) bool { return !s.RouterRestartedAt.IsZero() })
	r.spec.Paused = true
	r.until(func(s State) bool { return !s.PausedAt.IsZero() })
	r.pool.now = r.pool.now.Add(2 * r.spec.DisruptionTimeout)
	r.spec.Paused = false
	r.until(promoted)
}

func TestMissingRouterIsReportedOncePerRollout(t *testing.T) {
	tests := map[string]struct {
		router []Pod
		want   int
	}{
		"no_pod":      {nil, 1},
		"unready_pod": {[]Pod{{Instance: Instance{Name: "epp", UID: "epp"}}}, 0},
	}
	for name, test := range tests {
		t.Run(name, func(t *testing.T) {
			r := &run{pool: newPool(t), spec: testSpec()}
			r.pool.router = test.router
			r.until(promoted)
			if n := countOf(r.events, "RouterNotFound"); n != test.want {
				t.Errorf("RouterNotFound reported %d times, want %d", n, test.want)
			}
		})
	}
}
