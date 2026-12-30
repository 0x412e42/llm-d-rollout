package rollout

import (
	"errors"
	"slices"
	"strings"
	"testing"
)

func TestRolloutStartsOnlyWithEverySignal(t *testing.T) {
	r := &run{pool: newPool(t), spec: testSpec()}
	r.pool.checkErr = errors.New("no data for ttftP50")
	r.until(func(State) bool { return r.last.MetricsCheck != nil })
	if r.state.Phase != PhaseStable || r.state.Canary != nil || r.last.MetricsCheck.Problem != "no data for ttftP50" {
		t.Errorf("state = %+v, check %+v; want no rollout and the missing signal", r.state, r.last.MetricsCheck)
	}
	r.pool.checkErr = nil
	r.until(inPhase(PhasePreparing))
	if r.last.MetricsCheck == nil || r.last.MetricsCheck.Problem != "" {
		t.Errorf("check = %+v, want a passed one", r.last.MetricsCheck)
	}
}

func TestUnknownProfileHoldsTheRolloutButNotItsAbort(t *testing.T) {
	r := &run{pool: newPool(t), spec: testSpec()}
	r.until(inPhase(PhaseProgressing))
	r.spec.Profile = MetricsProfile{Name: "typo"}
	outcome := r.tick()
	if !outcome.Blocked || outcome.MetricsCheck == nil || !strings.Contains(outcome.MetricsCheck.Problem, "typo") {
		t.Errorf("outcome = %+v, want it blocked by the profile", outcome)
	}
	r.spec.Abort = true
	r.until(inPhase(PhaseRolledBack))
}

func TestWithoutHitRateNothingWaitsForAWarmCache(t *testing.T) {
	r := &run{pool: newPool(t), spec: testSpec()}
	r.spec.Profile.HitRate, r.pool.noHitRate = false, true
	r.spec.Steps = slices.DeleteFunc(r.spec.Steps, func(s Step) bool { return s.Analyze != nil && s.Analyze.Check == CheckLatency })
	r.until(func(s State) bool { return s.Step == 1 })
	r.pool.restart(&r.pool.deployments["v1"].Pods[0])
	r.pool.restartRouter()
	r.until(promoted)
	// The start, the stable pod, the router, two replacements, and two waitFor steps.
	if n := countOf(r.events, "WarmUpSkipped"); n != 7 {
		t.Errorf("WarmUpSkipped reported %d times, want 7; events %v", n, r.events)
	}
	if slices.Contains(r.events, "CanaryWarm") || slices.Contains(r.events, "StableWarm") || slices.Contains(r.events, "RouterWarm") {
		t.Errorf("events = %v, want no claim about a warm cache", r.events)
	}
}

func TestWindowsWithoutAHitRateAreNotAColdPlateau(t *testing.T) {
	r := &run{pool: newPool(t), spec: testSpec()}
	r.until(func(s State) bool { return s.Step == 2 })
	r.pool.noHitRate = true
	r.until(inPhase(PhaseRolledBack))
	if r.state.RollbackCause != CauseWarmUpTimeout || slices.Contains(r.events, "CanaryBelowStableHitRate") {
		t.Errorf("cause = %s, events %v; want a timeout without a low hit rate", r.state.RollbackCause, r.events)
	}
}

func TestStableHitRateIsUnknownWithoutData(t *testing.T) {
	r := &run{pool: newPool(t), spec: testSpec()}
	r.until(func(s State) bool { return s.Step == 1 })
	r.pool.noHitRate = true
	r.pool.restart(&r.pool.deployments["v1"].Pods[0])
	r.until(func(s State) bool { return !s.DisruptedAt.IsZero() })
	if r.state.StableHitRate != nil {
		t.Errorf("hit rate before the disruption = %v, want none", *r.state.StableHitRate)
	}
}
