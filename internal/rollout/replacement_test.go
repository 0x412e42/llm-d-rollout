package rollout

import (
	"math"
	"slices"
	"testing"
	"time"

	"llm-d-rollout/internal/rollout/layout"
)

func newReplacementRun(t *testing.T, maxSurge int, weights ...int) *run {
	r := newRun(t)
	r.pool.deployments["v1"].Replicas = 4
	r.pool.startDelay, r.pool.stopDelay = time.Minute, 30*time.Second
	r.pool.capacity = 4 + maxSurge
	for i := range r.pool.deployments["v1"].Pods {
		r.pool.startedAt[r.pool.deployments["v1"].Pods[i].Name] = start.Add(-time.Hour)
	}
	r.spec.StableReplicas = 4
	r.spec.Replacement.MaxSurge = maxSurge
	r.spec.Steps = nil
	for _, weight := range weights {
		r.spec.Steps = append(r.spec.Steps, SetWeight(weight))
	}
	return r
}

func (r *run) canaryPods(count int, stage ReplacementStage) func(State) bool {
	return func(s State) bool {
		return s.Split == layout.SplitPods && s.CanaryReplicas == count && s.Replacement == stage
	}
}

func (r *run) assertAllTrafficServed() {
	r.pool.t.Helper()
	if served := r.pool.share("v1") + r.pool.share("v2"); math.Abs(served-1) > 1e-6 {
		r.pool.t.Fatalf("%.2f of the traffic is served, state %+v", served, r.state)
	}
}

func TestPromotionStaysWithinThePoolSize(t *testing.T) {
	for name, maxSurge := range map[string]int{"surge": 1, "no_surge": 0} {
		t.Run(name, func(t *testing.T) {
			r := newReplacementRun(t, maxSurge, 10, 50)
			most, fewestReady, share := 0, 4, 0.0
			r.until(func(s State) bool {
				v1, v2 := r.pool.deployments["v1"], r.pool.deployments["v2"]
				if s.Phase.abortable() && s.DisruptedAt.IsZero() {
					most = max(most, len(v1.Pods)+len(v2.Pods))
					fewestReady = min(fewestReady, v1.ready(ClassStable)+v2.ready(ClassCanary))
				}
				if s.Phase.Active() {
					r.pool.settle()
					r.assertAllTrafficServed()
				}
				now := r.pool.share("v2")
				if now < share-1e-6 {
					t.Fatalf("the canary share fell from %.3f to %.3f, state %+v", share, now, s)
				}
				share = now
				return promoted(s)
			})
			if most != 4+maxSurge || fewestReady != 3+maxSurge {
				t.Errorf("between %d ready and %d pods, want %d and %d", fewestReady, most, 3+maxSurge, 4+maxSurge)
			}
			if n := countOf(r.events, "PodReplaced"); n != 3 {
				t.Errorf("%d checks between replacements, want 3", n)
			}
			if slices.Contains(r.events, "StableDisrupted") || slices.Contains(r.events, "ReplacementNotWarm") {
				t.Errorf("events = %v, want neither a disruption nor a cold replacement", r.events)
			}
			if got := r.pool.deployments["v2"].Replicas; got != 4 {
				t.Errorf("replicas after the promotion = %d, want 4", got)
			}
		})
	}
}

func TestReplacementContinuesWithoutAWarmCache(t *testing.T) {
	r := newReplacementRun(t, 1, 50)
	r.until(r.canaryPods(1, ReplacementWarmingUp))
	startedAt := r.pool.now
	r.pool.neverWarm = true
	r.until(r.canaryPods(1, ReplacementChecking))
	if waited := r.pool.now.Sub(startedAt); waited < r.spec.Replacement.WarmUpTimeout {
		t.Errorf("continued after %s, want %s", waited, r.spec.Replacement.WarmUpTimeout)
	}
	if !slices.Contains(r.events, "ReplacementNotWarm") {
		t.Errorf("events = %v, want a warning", r.events)
	}
	r.until(promoted)
}

func TestLowHitRateAfterAReplacementIsBoundedByItsWarmUpTimeout(t *testing.T) {
	r := newReplacementRun(t, 1, 50)
	r.spec.Checks["Health"] = r.spec.Checks["Latency"]
	r.until(r.canaryPods(1, ReplacementWarmingUp))
	r.pool.canaryHitRate, r.pool.canaryTTFT = warmHitRate/2, 0.5
	r.until(func(s State) bool { return !s.BelowStableSince.IsZero() })
	heldSince := r.pool.now
	r.until(inPhase(PhaseRollingBack))
	if held := r.pool.now.Sub(heldSince); held < r.spec.Replacement.WarmUpTimeout || r.state.RollbackCause != CauseWarmUpTimeout {
		t.Errorf("rolled back after %s with cause %s, want %s and %s", held, r.state.RollbackCause, r.spec.Replacement.WarmUpTimeout, CauseWarmUpTimeout)
	}
}

func TestReplacementCheckSurvivesARouterRestart(t *testing.T) {
	for _, stage := range []ReplacementStage{ReplacementWarmingUp, ReplacementChecking} {
		t.Run(string(stage), func(t *testing.T) {
			r := newReplacementRun(t, 1, 50)
			r.until(r.canaryPods(1, stage))
			r.pool.restartRouter()
			r.until(func(State) bool { return slices.Contains(r.events, "RouterWarm") })
			if r.state.CanaryReplicas != 1 || r.state.Replacement != stage {
				t.Errorf("%d canary pods in stage %q, want 1 in %q", r.state.CanaryReplicas, r.state.Replacement, stage)
			}
			r.until(promoted)
		})
	}
}

func TestDegradedReplacementIsRolledBack(t *testing.T) {
	r := newReplacementRun(t, 1, 50)
	r.until(r.canaryPods(3, ReplacementWarmingUp))
	r.pool.canaryITL = 0.05
	r.until(inPhase(PhaseRolledBack))
	if r.state.RollbackCause != CauseAnalysisFailed {
		t.Errorf("cause = %s, want %s", r.state.RollbackCause, CauseAnalysisFailed)
	}
}

func TestRollbackAtEveryPointKeepsServing(t *testing.T) {
	for name, maxSurge := range map[string]int{"surge": 1, "no_surge": 0} {
		t.Run(name, func(t *testing.T) {
			for ticks := 1; ; ticks++ {
				r := newReplacementRun(t, maxSurge, 10, 50)
				seen := 0
				r.until(func(s State) bool {
					if s.Phase == PhaseProgressing || s.Phase == PhasePromoting {
						seen++
					}
					return seen == ticks || s.Phase == PhaseSwitching
				})
				if r.state.Phase == PhaseSwitching {
					return
				}
				r.spec.Abort = true
				r.until(func(s State) bool {
					r.pool.settle()
					r.assertAllTrafficServed()
					return s.Phase == PhaseRolledBack
				})
				if v1, v2 := r.pool.deployments["v1"].Replicas, r.pool.deployments["v2"].Replicas; v1 != 4 || v2 != 0 {
					t.Fatalf("aborted after %d ticks: %d stable and %d canary pods, want 4 and 0", ticks, v1, v2)
				}
			}
		})
	}
}

func TestIdleCanaryMakesRoomForStable(t *testing.T) {
	r := newReplacementRun(t, 1, 50)
	r.until(r.canaryPods(3, ReplacementWarmingUp))
	r.pool.startDelay = 24 * time.Hour
	r.spec.Abort = true
	abortedAt := r.pool.now
	r.until(inPhase(PhaseRolledBack))
	if took := r.pool.now.Sub(abortedAt); took > rollbackAckTimeout {
		t.Errorf("the canary was removed after %s, although it had no traffic", took)
	}
}

func TestUnacknowledgedRollbackWaitsForStable(t *testing.T) {
	tests := map[string]struct {
		startDelay, held time.Duration
	}{
		"stable_becomes_ready": {5 * time.Minute, 5 * time.Minute},
		"stable_never_ready":   {24 * time.Hour, 10 * time.Minute},
	}
	for name, test := range tests {
		t.Run(name, func(t *testing.T) {
			r := newReplacementRun(t, 1, 50)
			r.until(r.canaryPods(3, ReplacementWarmingUp))
			r.pool.startDelay, r.pool.routerUp = test.startDelay, false
			r.spec.Abort = true
			abortedAt := r.pool.now
			r.until(inPhase(PhaseRolledBack))
			if held := r.pool.now.Sub(abortedAt); held < test.held || held > test.held+2*time.Minute {
				t.Errorf("the canary was removed after %s, want %s", held, test.held)
			}
			if n := countOf(r.events, "RollbackNotAcknowledged"); n != 1 {
				t.Errorf("RollbackNotAcknowledged reported %d times, want once", n)
			}
		})
	}
}

func TestLoweredWeightReturnsPodsToStable(t *testing.T) {
	r := newReplacementRun(t, 1, 75, 10)
	most := 0
	r.until(func(s State) bool {
		most = max(most, r.pool.deployments["v1"].Replicas+r.pool.deployments["v2"].Replicas)
		return s.Step == 2
	})
	if want := (layout.Layout{Split: layout.SplitPercent, Percent: 10, Canary: 1, Stable: 4}); r.state.layout() != want || most > 5 {
		t.Errorf("layout = %+v with at most %d pods, want %+v and 5", r.state.layout(), most, want)
	}
	r.until(promoted)
}

func TestChangedPoolSizeAppliesToTheNextWeight(t *testing.T) {
	r := newReplacementRun(t, 1, 50, 75)
	r.until(func(s State) bool { return s.Step == 1 })
	r.spec.StableReplicas, r.pool.capacity = 6, 7
	r.until(promoted)
	if got := r.pool.deployments["v2"].Replicas; got != 6 {
		t.Errorf("replicas after the promotion = %d, want 6", got)
	}
}

func (r *run) rollBack(cause RollbackCause) {
	t := &tick{Machine: Machine{Now: func() time.Time { return r.pool.now }}, spec: r.spec, state: r.state, now: r.pool.now}
	t.snapshot, _ = r.pool.Snapshot(r.pool.t.Context())
	t.resolve()
	t.rollBack(cause, "test")
	r.state = t.state
}

func (r *run) servingPods() int {
	serving := 0
	for name, class := range map[string]Class{"v1": ClassStable, "v2": ClassCanary} {
		if r.pool.share(name) > 0 {
			serving += r.pool.deployments[name].ready(class)
		}
	}
	return serving
}

func TestRollbackWithoutARejectionKeepsTheCapacity(t *testing.T) {
	for name, maxSurge := range map[string]int{"surge": 1, "no_surge": 0} {
		t.Run(name, func(t *testing.T) {
			for ticks := 1; ; ticks++ {
				r := newReplacementRun(t, maxSurge, 10, 50)
				seen := 0
				r.until(func(s State) bool {
					if s.Phase == PhaseProgressing || s.Phase == PhasePromoting {
						seen++
					}
					return seen == ticks || s.Phase == PhaseSwitching
				})
				if r.state.Phase == PhaseSwitching {
					return
				}
				r.pool.settle()
				r.rollBack(CauseInsufficientData)
				r.until(func(s State) bool {
					r.pool.settle()
					r.assertAllTrafficServed()
					if serving := r.servingPods(); serving < 3+maxSurge {
						t.Fatalf("rolled back after %d ticks: %d pods serve, want %d; state %+v", ticks, serving, 3+maxSurge, s)
					}
					return s.Phase == PhaseRolledBack
				})
				r.pool.settle()
				if v1, v2 := r.pool.deployments["v1"].Replicas, r.pool.deployments["v2"].Replicas; v1 != 4 || v2 != 0 {
					t.Fatalf("rolled back after %d ticks: %d stable and %d canary pods, want 4 and 0", ticks, v1, v2)
				}
			}
		})
	}
}

func TestRollbackPathDependsOnTheCause(t *testing.T) {
	for cause, atOnce := range map[RollbackCause]bool{
		CauseAborted: true, CauseAnalysisFailed: true, CauseProgressTimeout: true, CauseSuperseded: true,
		CauseAckTimeout: false, CauseInsufficientData: false, CauseRouterWarmUpFailed: false, CauseStableWarmUpFailed: false, CauseWarmUpTimeout: false,
	} {
		t.Run(string(cause), func(t *testing.T) {
			r := newReplacementRun(t, 1, 75)
			r.until(func(s State) bool { return s.Phase == PhasePromoting })
			events := len(r.events)
			r.rollBack(cause)
			if withdrawn := r.state.layout().Share() == 0; withdrawn != atOnce {
				t.Errorf("withdrawn at once = %t, want %t", withdrawn, atOnce)
			}
			r.until(inPhase(PhaseRolledBack))
			for _, event := range r.events[events:] {
				if event == "PodReplaced" || event == "ReplacementWarm" || event == "AnalysisPassed" {
					t.Errorf("the rollback ran a check: %s", event)
				}
			}
		})
	}
}

func TestRollbackWithoutARejectionAlwaysFinishes(t *testing.T) {
	tests := map[string]struct {
		change      func(*run)
		atMost      time.Duration
		unconfirmed int
	}{
		"router_stuck":       {func(r *run) { r.pool.routerUp = false }, 15 * time.Minute, 1},
		"stable_never_ready": {func(r *run) { r.pool.startDelay = 24 * time.Hour }, 15 * time.Minute, 0},
		"canary_deleted":     {func(r *run) { delete(r.pool.deployments, "v2") }, 5 * time.Minute, 0},
	}
	for name, test := range tests {
		t.Run(name, func(t *testing.T) {
			r := newReplacementRun(t, 1, 75)
			r.until(func(s State) bool { return s.Phase == PhasePromoting })
			r.rollBack(CauseInsufficientData)
			startedAt := r.pool.now
			test.change(r)
			r.until(func(s State) bool {
				r.pool.settle()
				r.assertAllTrafficServed()
				return s.Phase == PhaseRolledBack
			})
			if took := r.pool.now.Sub(startedAt); took > test.atMost {
				t.Errorf("the rollback took %s, want at most %s", took, test.atMost)
			}
			if n := countOf(r.events, "RollbackNotAcknowledged"); n != test.unconfirmed {
				t.Errorf("RollbackNotAcknowledged reported %d times, want %d", n, test.unconfirmed)
			}
			if got := r.state.StableReplicas; got != 4 {
				t.Errorf("stable replicas = %d, want 4", got)
			}
		})
	}
}
