package rollout

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"math"
	"slices"
	"strings"
	"testing"
	"time"
)

const (
	reloadDelay = 40 * time.Second
	warmUpTime  = 4 * time.Minute
	warmHitRate = 0.8
)

var start = time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)

type split struct {
	byPods bool
	share  float64
}

// pool simulates the router, the model servers, and Prometheus.
type pool struct {
	t           *testing.T
	now         time.Time
	deployments map[string]*Deployment
	nextPod     int

	written   split
	writtenAt time.Time
	loaded    split
	routerUp  bool
	// startedAt is when each pod started with a cold cache.
	startedAt map[string]time.Time
	stoppedAt map[string]time.Time
	// startDelay and stopDelay are how long pods take to become Ready and to stop.
	startDelay time.Duration
	stopDelay  time.Duration
	// capacity limits the running pods if there is a startDelay.
	capacity int

	canaryITL    float64
	canaryErrors float64
	canaryTTFT   float64
	requests     float64
	neverWarm    bool
	compared     []float64
	deleted      []string
	protected    map[string]Protection
	effectErr    error
	routerErr    error

	router          []Pod
	routerColdSince time.Time

	coldSince map[string]time.Time
	// restartedHitRate is where the hit rate of restarted pods settles.
	restartedHitRate float64
	// canaryHitRate is where the hit rate of the canary settles.
	canaryHitRate float64
	// observedShare replaces the loaded share unless it is 0.
	observedShare float64
	overflowRate  float64
	checkErr      error
	// noHitRate drops the hit rate from every window.
	noHitRate bool
}

func newPool(t *testing.T) *pool {
	p := &pool{t: t, now: start, routerUp: true, router: []Pod{{Instance: Instance{Name: "epp", UID: "epp"}, Ready: true}}, canaryITL: 0.01, canaryTTFT: 0.1, requests: 100,
		startedAt: map[string]time.Time{}, stoppedAt: map[string]time.Time{}, protected: map[string]Protection{}, coldSince: map[string]time.Time{}, restartedHitRate: warmHitRate, canaryHitRate: warmHitRate, deployments: map[string]*Deployment{
			"v1": {Name: "v1", Version: "1", Replicas: 3},
			"v2": {Name: "v2", Version: "2"},
		}}
	p.settle()
	return p
}

func (p *pool) settle() {
	if p.routerUp && p.now.Sub(p.writtenAt) >= reloadDelay {
		p.loaded = p.written
	}
	for _, d := range p.deployments {
		p.resize(d)
	}
	p.startPods()
}

func (p *pool) resize(d *Deployment) {
	d.Pods = slices.DeleteFunc(d.Pods, func(pod Pod) bool {
		stopped, stopping := p.stoppedAt[pod.Name]
		return stopping && p.now.Sub(stopped) >= p.stopDelay
	})
	running := 0
	for i, pod := range d.Pods {
		if _, stopping := p.stoppedAt[pod.Name]; stopping {
			continue
		}
		running++
		if running > d.Replicas {
			p.stoppedAt[pod.Name] = p.now
			d.Pods[i].Ready = false
		}
	}
	if p.stopDelay == 0 && len(d.Pods) > d.Replicas {
		d.Pods = d.Pods[:d.Replicas]
	}
	for ; running < d.Replicas; running++ {
		p.nextPod++
		name := fmt.Sprintf("%s-%d", d.Name, p.nextPod)
		d.Pods = append(d.Pods, Pod{Instance: Instance{Name: name, UID: name}, Class: ClassPending, Ready: p.startDelay == 0})
		p.startedAt[name] = p.now
	}
}

// startPods makes pods Ready after the start delay, if the cluster has room.
func (p *pool) startPods() {
	if p.startDelay == 0 {
		return
	}
	occupied := 0
	for _, d := range p.deployments {
		for _, pod := range d.Pods {
			if _, stopping := p.stoppedAt[pod.Name]; stopping || pod.Ready {
				occupied++
			}
		}
	}
	for _, d := range p.deployments {
		for i, pod := range d.Pods {
			_, stopping := p.stoppedAt[pod.Name]
			if stopping || pod.Ready || occupied >= p.capacity || p.now.Sub(p.startedAt[pod.Name]) < p.startDelay {
				continue
			}
			d.Pods[i].Ready = true
			occupied++
		}
	}
}

// share mirrors the screener: a listed canary class gets the loaded share, old and
// pending get nothing, and the unlisted classes share the rest by pod count.
// Without unlisted pods, that rest is lost.
func (p *pool) share(name string) float64 {
	canaryPods, stablePods := 0, 0
	for _, d := range p.deployments {
		canaryPods += d.ready(ClassCanary)
		stablePods += d.ready(ClassStable)
	}
	canaryShare := 0.0
	switch {
	case canaryPods == 0:
	case p.loaded.byPods:
		canaryShare = float64(canaryPods) / float64(canaryPods+stablePods)
	case stablePods == 0 && p.loaded.share < 1:
		return 0
	default:
		canaryShare = p.loaded.share
	}
	d, share := p.deployments[name], 0.0
	if d == nil {
		return 0
	}
	if canaryPods > 0 {
		share += canaryShare * float64(d.ready(ClassCanary)) / float64(canaryPods)
	}
	if stablePods > 0 {
		share += (1 - canaryShare) * float64(d.ready(ClassStable)) / float64(stablePods)
	}
	return share
}

func (p *pool) SetShare(_ context.Context, share float64) error {
	return p.write(split{share: share})
}

func (p *pool) SplitByPods(context.Context) error {
	return p.write(split{byPods: true})
}

func (p *pool) write(split split) error {
	if p.written != split {
		p.written, p.writtenAt = split, p.now
	}
	return errors.Join(p.effectErr, p.routerErr)
}

func (p *pool) VerifyShare(_ context.Context, version string, share float64) (bool, error) {
	for name, d := range p.deployments {
		if d.Version == version {
			return p.routerErr == nil && math.Abs(p.share(name)-share) < 1e-6, p.routerErr
		}
	}
	return p.routerErr == nil && share == 0, p.routerErr
}

func (p *pool) Snapshot(context.Context) (Snapshot, error) {
	snapshot := Snapshot{Deployments: map[string]Deployment{}, Router: slices.Clone(p.router)}
	for name, d := range p.deployments {
		observed := *d
		observed.Pods = slices.Clone(d.Pods)
		snapshot.Deployments[name] = observed
	}
	return snapshot, nil
}

func (p *pool) Scale(_ context.Context, name string, replicas int) error {
	if replicas == 0 && !p.loaded.byPods && p.share(name) > 0 && p.now.Sub(p.writtenAt) < rollbackAckTimeout-time.Second {
		p.t.Errorf("%s scaled to zero while it still has share %.2f", name, p.share(name))
	}
	if d := p.deployments[name]; d != nil {
		d.Replicas = replicas
	}
	return p.effectErr
}

func (p *pool) Label(_ context.Context, pod string, class Class) error {
	for _, d := range p.deployments {
		for i := range d.Pods {
			if d.Pods[i].Name == pod {
				d.Pods[i].Class = class
			}
		}
	}
	return p.effectErr
}

func (p *pool) Delete(_ context.Context, name string) error {
	delete(p.deployments, name)
	p.deleted = append(p.deleted, name)
	return p.effectErr
}

func (p *pool) Protect(_ context.Context, name string, protection Protection) error {
	p.protected[name] = protection
	return p.effectErr
}

func (p *pool) classOf(name string) Class {
	for _, d := range p.deployments {
		for _, pod := range d.Pods {
			if pod.Name == name {
				return pod.Class
			}
		}
	}
	return ClassNone
}

func (p *pool) restart(pod *Pod) {
	pod.Restarts++
	p.coldSince[pod.Name] = p.now
}

func (p *pool) restartRouter() {
	p.router[0].Restarts++
	p.router[0].Ready = true
	p.routerColdSince = p.now
}

func (p *pool) Check(context.Context, Subject, []Signal, time.Duration) error {
	return p.checkErr
}

func (p *pool) Compare(_ context.Context, stable, canary Subject, _ []Signal, _ time.Duration) (Comparison, error) {
	if p.loaded != p.written && !p.loaded.byPods && !p.written.byPods {
		p.t.Error("analysis ran before the router loaded the share")
	}
	p.compared = append(p.compared, p.share("v2"))
	canaryTTFT := 0.9
	if p.now.Sub(p.writtenAt) > warmUpTime && p.now.Sub(p.routerColdSince) > warmUpTime {
		canaryTTFT = p.canaryTTFT
	}
	stats := func(subject Subject, errors, itl, ttft float64) Stats {
		return Stats{
			Requests: p.requests, HitRate: p.observedHitRate(p.averageHitRate(subject, p.now)),
			Signals: map[Signal]*float64{errorRate: &errors, tokenP95: &itl, firstTokenP50: &ttft, firstTokenP99: &ttft},
		}
	}
	return Comparison{
		Stable:        stats(stable, 0, 0.01, 0.1),
		Canary:        stats(canary, p.canaryErrors, p.canaryITL, canaryTTFT),
		Drawn:         10 * p.requests,
		ObservedShare: cmp.Or(p.observedShare, p.share("v2")),
		OverflowRate:  p.overflowRate,
	}, nil
}

func (p *pool) Warm(_ context.Context, subject Subject, window time.Duration, windows int) ([]CacheSample, error) {
	requests := p.requests
	if p.share("v"+subject.Version) == 0 {
		requests = 0
	}
	samples := make([]CacheSample, windows)
	for i := range samples {
		at := p.now.Add(-time.Duration(windows-1-i) * window)
		rate := p.averageHitRate(subject, at)
		if p.neverWarm {
			rate = float64(i%2) * 0.5
		}
		samples[i] = CacheSample{Requests: requests, HitRate: p.observedHitRate(rate)}
	}
	return samples, nil
}

func (p *pool) observedHitRate(rate float64) *float64 {
	if p.noHitRate {
		return nil
	}
	return &rate
}

func (p *pool) averageHitRate(subject Subject, at time.Time) float64 {
	total := 0.0
	for _, pod := range subject.Pods {
		total += p.hitRate(pod, at)
	}
	return total / float64(len(subject.Pods))
}

func (p *pool) hitRate(pod string, at time.Time) float64 {
	warmed := func(since time.Time) float64 {
		return min(1, max(0, float64(at.Sub(since))/float64(warmUpTime)))
	}
	indexed := 1.0
	if at.After(p.routerColdSince) {
		indexed = warmed(p.routerColdSince)
	}
	if p.classOf(pod) == ClassCanary {
		since := p.startedAt[pod]
		if !p.loaded.byPods && p.writtenAt.After(since) {
			since = p.writtenAt
		}
		return p.canaryHitRate * warmed(since) * indexed
	}
	if since, restarted := p.coldSince[pod]; restarted && at.After(since) {
		return p.restartedHitRate * warmed(since) * indexed
	}
	return warmHitRate * indexed
}

var (
	errorRate     = Signal{Name: "errorRate"}
	tokenP95      = Signal{Name: "itl", Quantile: 0.95}
	firstTokenP50 = Signal{Name: "ttft", Quantile: 0.5}
	firstTokenP99 = Signal{Name: "ttft", Quantile: 0.99}
)

// testChecks are the presets of the chart.
func testChecks() map[string]Check {
	health := Check{
		{Name: "errorRate", Signal: errorRate, MaxIncreasePoints: new(5)},
		{Name: "itlP95", Signal: tokenP95, MaxIncreasePercent: new(20)},
	}
	latency := append(slices.Clone(health),
		Criterion{Name: "ttftP50", Signal: firstTokenP50, MaxIncreasePercent: new(20), CacheSensitive: true},
		Criterion{Name: "ttftP99", Signal: firstTokenP99, MaxIncreasePercent: new(100), CacheSensitive: true, MinRequests: 200},
	)
	return map[string]Check{"Health": health, "Latency": latency}
}

func testSpec() Spec {
	warmUp := WarmUp{Timeout: 15 * time.Minute, MinHitRatePercent: new(80)}
	return Spec{
		CanaryDeployment: "v2",
		StableReplicas:   3,
		Steps: []Step{
			SetWeight(10),
			Analyze{Check: "Health", Interval: 30 * time.Second, Count: 3, FailureLimit: 1, Timeout: time.Hour},
			Analyze{Check: "Latency", WarmUp: warmUp, Interval: 30 * time.Second, Count: 3, Timeout: time.Hour},
			SetWeight(50),
			Analyze{Check: "Latency", WarmUp: warmUp, Interval: 30 * time.Second, Count: 3, Timeout: time.Hour},
		},
		Replacement: Replacement{
			MaxSurge: 1, WarmUpTimeout: 10 * time.Minute,
			HealthCheck: Analyze{Check: "Health", WarmUp: WarmUp{Timeout: 10 * time.Minute}, Interval: 15 * time.Second, Count: 3, FailureLimit: 1, Timeout: time.Hour},
		},
		ProgressTimeout:   10 * time.Minute,
		DisruptionTimeout: 6 * time.Hour,
		Window:            time.Minute,
		Profile: MetricsProfile{
			Name: "engine", Known: true, HitRate: true, Signals: map[string]bool{"errorRate": false, "itl": true, "ttft": true},
		},
		Checks: testChecks(),
		Limits: Limits{
			OverflowPercent: 5, WarmUpTolerancePercent: 5, MinRequests: 20,
			MinHitRatePercent: 80, HitRateGapPoints: 3,
		},
	}
}

type run struct {
	pool   *pool
	spec   Spec
	state  State
	last   Outcome
	events []string
	// messages holds the message of the last event with each reason.
	messages map[string]string
}

func (r *run) tick() Outcome {
	r.pool.t.Helper()
	r.pool.settle()
	machine := Machine{Router: r.pool, Metrics: r.pool, Workload: r.pool, Now: func() time.Time { return r.pool.now }}
	outcome, err := machine.Tick(context.Background(), r.spec, r.state)
	if err != nil {
		r.pool.t.Fatalf("tick in phase %q: %v", r.state.Phase, err)
	}
	return outcome
}

// until advances simulated time until done holds or a simulated day passes.
func (r *run) until(done func(State) bool) {
	r.pool.t.Helper()
	for r.pool.now.Before(start.Add(24 * time.Hour)) {
		outcome := r.tick()
		r.state, r.last = outcome.State, outcome
		for _, event := range outcome.Events {
			r.events = append(r.events, event.Reason)
			if r.messages == nil {
				r.messages = map[string]string{}
			}
			r.messages[event.Reason] = event.Message
		}
		if done(r.state) {
			return
		}
		r.pool.now = r.pool.now.Add(outcome.RequeueAfter)
	}
	r.pool.t.Fatalf("no progress, state %+v, events %v", r.state, r.events)
}

func inPhase(phase Phase) func(State) bool {
	return func(s State) bool { return s.Phase == phase }
}

// sampling reports whether the cache-sensitive step has finished its warm-up.
func sampling(step int) func(State) bool {
	return func(s State) bool { return s.Step == step && !s.WarmedAt.IsZero() }
}

func promoted(s State) bool {
	return s.Phase == PhaseStable && s.Stable.Version == "2"
}

func TestHealthyColdCanaryIsPromoted(t *testing.T) {
	r := &run{pool: newPool(t), spec: testSpec()}
	r.until(promoted)
	if slices.Contains(r.events, "AnalysisSampleFailed") {
		t.Errorf("a cold cache failed analysis: %v", r.events)
	}
	if !slices.Contains(r.pool.compared, 0.1) || !slices.Contains(r.pool.compared, 2.0/3) {
		t.Errorf("analysis covered shares %v, want 0.1 and 2/3", r.pool.compared)
	}
	r.tick()
	if got := r.pool.deployments["v1"].Replicas; got != 0 {
		t.Errorf("old replicas = %d, want 0", got)
	}
	if got := r.pool.share("v2"); got != 1 {
		t.Errorf("new version share = %v, want 1", got)
	}
}

func TestDegradedCanaryIsRolledBack(t *testing.T) {
	tests := map[string]func(*pool){
		"slow_tokens": func(p *pool) { p.canaryITL = 0.05 },
		"errors":      func(p *pool) { p.canaryErrors = 0.5 },
		"overflow":    func(p *pool) { p.overflowRate = 0.2 },
	}
	for name, degrade := range tests {
		t.Run(name, func(t *testing.T) {
			r := &run{pool: newPool(t), spec: testSpec()}
			r.until(func(s State) bool { return s.Step == 4 })
			degrade(r.pool)
			r.until(inPhase(PhaseRolledBack))
			r.pool.settle()
			if got := r.pool.deployments["v2"].Replicas; got != 0 {
				t.Errorf("canary replicas = %d, want 0", got)
			}
			if got := r.pool.share("v1"); got != 1 {
				t.Errorf("stable share = %v, want 1", got)
			}
			if outcome := r.tick(); outcome.State.Phase != PhaseRolledBack {
				t.Errorf("rejected version restarted in phase %s", outcome.State.Phase)
			}
		})
	}
}

// Each decision is made twice from the same state, as after a crash between
// the effects of a tick and its status update.
func TestRepeatedTicksReachTheSameResult(t *testing.T) {
	r := &run{pool: newPool(t), spec: testSpec()}
	r.until(func(s State) bool {
		again := r.tick()
		return promoted(again.State)
	})
}

func TestFailedEffectKeepsState(t *testing.T) {
	r := &run{pool: newPool(t), spec: testSpec()}
	r.until(inPhase(PhaseSwitching))
	r.pool.effectErr = errors.New("api server is down")
	machine := Machine{Router: r.pool, Metrics: r.pool, Workload: r.pool, Now: func() time.Time { return r.pool.now }}
	outcome, err := machine.Tick(context.Background(), r.spec, r.state)
	if err == nil || outcome.State.Phase != PhaseSwitching {
		t.Fatalf("phase = %s, err = %v; want the same phase and an error", outcome.State.Phase, err)
	}
	r.pool.effectErr = nil
	r.until(promoted)
}

func TestCanaryIsFullSizeBeforeTheSwitch(t *testing.T) {
	r := &run{pool: newPool(t), spec: testSpec()}
	r.until(inPhase(PhaseSwitching))
	if got := r.pool.deployments["v2"].ready(ClassCanary); got != r.spec.StableReplicas {
		t.Errorf("ready canary pods at the switch = %d, want %d", got, r.spec.StableReplicas)
	}
}

func TestPendingPodsGetNoTraffic(t *testing.T) {
	r := &run{pool: newPool(t), spec: testSpec()}
	r.pool.deployments["v2"].Replicas = 1
	r.until(inPhase(PhasePreparing))
	outcome := r.tick()
	if outcome.UnlabeledPods != 1 {
		t.Errorf("unlabeled pods = %d, want 1", outcome.UnlabeledPods)
	}
	if got := r.pool.share("v2"); got != 0 {
		t.Errorf("canary share before the router is ready = %v, want 0", got)
	}
}

func TestRollbackTriggers(t *testing.T) {
	tests := []struct {
		name   string
		phase  Phase
		change func(*run)
		cause  RollbackCause
	}{
		{"abort", PhaseProgressing, func(r *run) { r.spec.Abort = true }, CauseAborted},
		{"abort_with_broken_spec", PhaseProgressing, func(r *run) { r.spec.Abort, r.spec.StableReplicas = true, 0 }, CauseAborted},
		{"abort_while_promoting", PhasePromoting, func(r *run) { r.spec.Abort = true }, CauseAborted},
		{"new_canary", PhaseProgressing, func(r *run) { r.spec.CanaryDeployment = "v3" }, CauseSuperseded},
		{"canary_template_changed", PhaseProgressing, func(r *run) { r.pool.deployments["v2"].Version = "2b" }, CauseSuperseded},
		{"canary_deleted", PhaseProgressing, func(r *run) { delete(r.pool.deployments, "v2") }, CauseCanaryMissing},
		{"cache_never_settles", PhaseProgressing, func(r *run) { r.pool.neverWarm = true }, CauseWarmUpTimeout},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			r := &run{pool: newPool(t), spec: testSpec()}
			r.until(inPhase(test.phase))
			test.change(r)
			r.until(inPhase(PhaseRolledBack))
			if r.state.RollbackCause != test.cause {
				t.Errorf("cause = %s, want %s", r.state.RollbackCause, test.cause)
			}
		})
	}
}

func TestAbortAfterTheSwitchDoesNotUndoIt(t *testing.T) {
	r := &run{pool: newPool(t), spec: testSpec()}
	r.until(inPhase(PhaseSwitching))
	r.spec.Abort = true
	r.until(promoted)
}

func TestRollbackWaitsForTheRouterOnlyUntilTheTimeout(t *testing.T) {
	r := &run{pool: newPool(t), spec: testSpec()}
	r.until(func(s State) bool { return s.Step == 1 })
	r.pool.routerUp = false
	r.spec.Abort = true
	r.until(inPhase(PhaseRollingBack))
	startedAt := r.pool.now
	r.tick()
	r.pool.now = startedAt.Add(rollbackAckTimeout - time.Second)
	if outcome := r.tick(); outcome.State.Phase != PhaseRollingBack || r.pool.deployments["v2"].Replicas == 0 {
		t.Fatalf("phase %s, canary replicas %d: finished before the timeout", outcome.State.Phase, r.pool.deployments["v2"].Replicas)
	}
	r.until(inPhase(PhaseRolledBack))
	if took := r.pool.now.Sub(startedAt); took > rollbackAckTimeout+pollInterval {
		t.Errorf("the rollback took %s, want about %s", took, rollbackAckTimeout)
	}
	if n := countOf(r.events, "RollbackNotAcknowledged"); n != 1 {
		t.Errorf("RollbackNotAcknowledged reported %d times, want once", n)
	}
	r.pool.settle()
	if got := r.pool.share("v1"); got != 1 {
		t.Errorf("stable share = %v, want 1", got)
	}
}

func TestRollbackFinishesWhileTheRouterCannotBeReached(t *testing.T) {
	r := &run{pool: newPool(t), spec: testSpec()}
	r.until(func(s State) bool { return s.Step == 1 })
	r.spec.Abort = true
	r.until(inPhase(PhaseRollingBack))
	r.pool.routerErr = errors.New("metrics are down")
	machine := Machine{Router: r.pool, Metrics: r.pool, Workload: r.pool, Now: func() time.Time { return r.pool.now }}
	if _, err := machine.Tick(context.Background(), r.spec, r.state); err == nil {
		t.Error("the error was hidden before the timeout")
	}
	r.pool.now = r.pool.now.Add(rollbackAckTimeout)
	r.until(inPhase(PhaseRolledBack))
	if got := r.pool.deployments["v2"].Replicas; got != 0 {
		t.Errorf("canary replicas = %d, want 0", got)
	}
}

func TestUnacknowledgedShareRollsBack(t *testing.T) {
	r := &run{pool: newPool(t), spec: testSpec()}
	r.until(func(s State) bool { return s.AppliedPercent == 10 })
	r.pool.routerUp = false
	r.until(inPhase(PhaseRollingBack))
	if len(r.pool.compared) > 0 {
		t.Error("analysis ran without an acknowledged share")
	}
	r.pool.routerUp = true
	r.until(inPhase(PhaseRolledBack))
	assertRetriedOnlyByHand(t, r, CauseAckTimeout)
}

func TestSlowPodsDoNotShortenTheAckTimeout(t *testing.T) {
	r := &run{pool: newPool(t), spec: testSpec()}
	canary := r.pool.deployments["v2"]
	r.until(func(State) bool { return canary.Replicas == 1 })
	r.pool.settle()
	canary.Pods[0].Ready = false
	r.pool.now = r.pool.now.Add(r.spec.ProgressTimeout - time.Minute)
	r.tick()
	canary.Pods[0].Ready = true
	r.pool.routerUp = false
	r.until(func(s State) bool { return s.AppliedPercent == 10 })
	writtenAt := r.pool.now
	r.until(inPhase(PhaseRollingBack))
	if waited := r.pool.now.Sub(writtenAt); waited < r.spec.ProgressTimeout {
		t.Errorf("waited %s for the router, want %s", waited, r.spec.ProgressTimeout)
	}
}

func TestInsufficientTrafficHoldsTheShare(t *testing.T) {
	r := &run{pool: newPool(t), spec: testSpec()}
	r.until(func(s State) bool { return s.Step == 1 })
	r.pool.requests = 1
	r.until(func(s State) bool { return s.Inconclusive == 10 })
	if r.state.AppliedPercent != 10 || r.state.Samples != 0 {
		t.Errorf("percent %d with %d samples, want 10 with 0", r.state.AppliedPercent, r.state.Samples)
	}
	r.pool.requests = 100
	r.until(promoted)
}

func TestInsufficientTrafficRollsBackAfterTheTimeout(t *testing.T) {
	r := &run{pool: newPool(t), spec: testSpec()}
	r.until(func(s State) bool { return s.Step == 1 })
	startedAt := r.state.StepStartedAt
	r.pool.requests = 1
	r.until(func(s State) bool { return s.Inconclusive > 0 })
	r.spec.Paused = true
	r.until(func(s State) bool { return !s.PausedAt.IsZero() })
	pause := 2 * time.Hour
	r.pool.now = r.pool.now.Add(pause)
	r.spec.Paused = false
	r.until(inPhase(PhaseRollingBack))
	timeout := r.spec.Steps[1].(Analyze).Timeout
	if took := r.pool.now.Sub(startedAt) - pause; took < timeout || took > timeout+r.spec.Steps[1].(Analyze).Interval {
		t.Errorf("rolled back after %s without the pause, want %s", took, timeout)
	}
	r.until(inPhase(PhaseRolledBack))
	r.pool.requests = 100
	assertRetriedOnlyByHand(t, r, CauseInsufficientData)
}

func TestHoldsThatRestartTheStepRestartItsTimeout(t *testing.T) {
	tests := map[string]struct {
		disrupt func(*pool)
		ended   string
	}{
		"stable": {func(p *pool) { p.restart(&p.deployments["v1"].Pods[0]) }, "StableWarm"},
		"router": {(*pool).restartRouter, "RouterWarm"},
	}
	for name, test := range tests {
		t.Run(name, func(t *testing.T) {
			r := &run{pool: newPool(t), spec: testSpec()}
			r.until(sampling(2))
			ended := countOf(r.events, test.ended)
			test.disrupt(r.pool)
			r.until(func(State) bool { return countOf(r.events, test.ended) > ended })
			if r.state.Step != 2 || !r.state.StepStartedAt.Equal(r.pool.now) {
				t.Errorf("step %d started at %v, want step 2 at the end of the hold %v", r.state.Step, r.state.StepStartedAt, r.pool.now)
			}
		})
	}
}

func TestFirstSampleAfterLowTrafficDoesNotCount(t *testing.T) {
	r := &run{pool: newPool(t), spec: testSpec()}
	r.until(sampling(2))
	r.pool.requests = 0
	r.until(func(s State) bool { return s.Inconclusive == 3 })
	r.pool.requests, r.pool.canaryErrors = 100, 0.9
	r.until(func(s State) bool { return s.Inconclusive == 0 })
	resumedAt := r.pool.now
	r.pool.canaryErrors = 0
	r.until(func(s State) bool { return s.Samples == 1 })
	if waited := r.pool.now.Sub(resumedAt); waited < r.spec.Window || r.state.Failures != 0 {
		t.Errorf("sampled after %s with %d failures, want at least %s with none", waited, r.state.Failures, r.spec.Window)
	}
	r.until(promoted)
}

func TestErrorsAfterLowTrafficStillFail(t *testing.T) {
	r := &run{pool: newPool(t), spec: testSpec()}
	r.until(sampling(2))
	r.pool.requests = 0
	r.until(func(s State) bool { return s.Inconclusive == 3 })
	r.pool.requests, r.pool.canaryErrors = 100, 0.9
	r.until(inPhase(PhaseRolledBack))
	if r.state.RollbackCause != CauseAnalysisFailed {
		t.Errorf("cause = %s, want %s", r.state.RollbackCause, CauseAnalysisFailed)
	}
}

func TestRollbackEndsTheHoldForInsufficientTraffic(t *testing.T) {
	r := &run{pool: newPool(t), spec: testSpec()}
	r.until(func(s State) bool { return s.Step == 1 })
	r.pool.requests = 1
	r.until(func(s State) bool { return s.Inconclusive > 0 })
	r.spec.Abort = true
	r.until(inPhase(PhaseRollingBack))
	if r.state.Inconclusive != 0 {
		t.Errorf("%d inconclusive samples left after the rollback began, want 0", r.state.Inconclusive)
	}
}

func TestPauseHoldsTheStepAndItsTimeout(t *testing.T) {
	r := &run{pool: newPool(t), spec: testSpec()}
	r.until(func(s State) bool { return s.Step == 2 })
	r.spec.Paused = true
	resumeAt := r.pool.now.Add(2 * time.Hour)
	r.until(func(State) bool { return r.pool.now.After(resumeAt) })
	if r.state.Step != 2 {
		t.Fatalf("step = %d while paused, want 2", r.state.Step)
	}
	r.spec.Paused = false
	r.until(promoted)
}

func TestColdStablePodsHoldTheRolloutUntilWarm(t *testing.T) {
	tests := map[string]func(*pool){
		"pod_restarted": func(p *pool) { p.restart(&p.deployments["v1"].Pods[0]) },
		"pod_replaced": func(p *pool) {
			p.deployments["v1"].Pods = p.deployments["v1"].Pods[1:]
			p.settle()
			p.coldSince[p.deployments["v1"].Pods[2].Name] = p.now
		},
	}
	for name, disrupt := range tests {
		t.Run(name, func(t *testing.T) {
			r := &run{pool: newPool(t), spec: testSpec()}
			r.until(func(s State) bool { return s.Step == 2 && s.Samples == 1 })
			disruptedAt := r.pool.now
			disrupt(r.pool)
			r.until(func(s State) bool { return !s.DisruptedAt.IsZero() })
			r.until(func(s State) bool { return s.DisruptedAt.IsZero() })
			warmAt := r.pool.now
			if held := warmAt.Sub(disruptedAt); held < warmUpTime {
				t.Errorf("held for %s, but warming up takes %s", held, warmUpTime)
			}
			if r.state.Step != 2 || r.state.Samples != 0 || !r.state.DisruptedAt.IsZero() {
				t.Errorf("state after the hold = %+v, want step 2 without samples", r.state)
			}
			r.until(func(s State) bool { return s.Samples == 1 })
			if sampled := r.state.LastSampleAt.Sub(warmAt); sampled < r.spec.Window {
				t.Errorf("first sample %s after the hold covers the cold cache", sampled)
			}
			r.until(promoted)
			if n := countOf(r.events, "StableDisrupted"); n != 1 {
				t.Errorf("StableDisrupted reported %d times, want once", n)
			}
		})
	}
}

func TestSlowStartOfAStablePodExtendsTheHold(t *testing.T) {
	r := &run{pool: newPool(t), spec: testSpec()}
	r.until(sampling(2))
	replacement := &r.pool.deployments["v1"].Pods[0]
	r.pool.restart(replacement)
	replacement.Ready = false
	readyAt := r.pool.now.Add(2 * r.spec.plateauTime())
	r.until(func(State) bool { return !r.pool.now.Before(readyAt) })
	if r.state.DisruptedAt.IsZero() {
		t.Error("the hold ended before the pod was Ready")
	}
	r.pool.deployments["v1"].Pods[0].Ready = true
	readyAt = r.pool.now
	r.until(func(s State) bool { return s.DisruptedAt.IsZero() })
	if held := r.pool.now.Sub(readyAt); held < r.spec.plateauTime() {
		t.Errorf("held for %s after the pod became Ready, want at least %s", held, r.spec.plateauTime())
	}
	r.until(promoted)
}

func TestAnotherRestartExtendsTheHold(t *testing.T) {
	r := &run{pool: newPool(t), spec: testSpec()}
	r.until(sampling(2))
	r.pool.restart(&r.pool.deployments["v1"].Pods[0])
	r.until(func(s State) bool { return !s.DisruptedAt.IsZero() })
	first := r.state.DisruptedAt
	r.pool.now = r.pool.now.Add(warmUpTime)
	r.pool.restart(&r.pool.deployments["v1"].Pods[1])
	second := r.pool.now
	r.until(func(s State) bool { return s.StableSince.Equal(second) })
	if !r.state.DisruptedAt.Equal(first) {
		t.Error("another restart must not extend the timeout")
	}
	r.until(func(s State) bool { return s.DisruptedAt.IsZero() })
	if held := r.pool.now.Sub(second); held < warmUpTime {
		t.Errorf("held for %s after the second restart, want at least %s", held, warmUpTime)
	}
}

func TestColdStablePodsRollBackAfterTheTimeout(t *testing.T) {
	r := &run{pool: newPool(t), spec: testSpec()}
	r.until(sampling(2))
	r.pool.requests = 1
	r.pool.restart(&r.pool.deployments["v1"].Pods[0])
	disruptedAt := r.pool.now
	r.until(inPhase(PhaseRolledBack))
	if r.state.RollbackCause != CauseStableWarmUpFailed {
		t.Errorf("cause = %s, want %s", r.state.RollbackCause, CauseStableWarmUpFailed)
	}
	if held := r.pool.now.Sub(disruptedAt); held < r.spec.DisruptionTimeout {
		t.Errorf("rolled back after %s, want %s", held, r.spec.DisruptionTimeout)
	}
}

func TestVersionIsRetriedByHandAfterStableStayedCold(t *testing.T) {
	r := &run{pool: newPool(t), spec: testSpec()}
	r.until(sampling(2))
	r.pool.requests = 1
	r.pool.restart(&r.pool.deployments["v1"].Pods[0])
	r.until(inPhase(PhaseRolledBack))
	r.pool.requests = 100
	assertRetriedOnlyByHand(t, r, CauseStableWarmUpFailed)
}

func TestVersionIsRetriedByHandAfterWarmUpTimeout(t *testing.T) {
	r := &run{pool: newPool(t), spec: testSpec()}
	r.until(func(s State) bool { return s.Step == 2 })
	r.pool.neverWarm = true
	r.until(inPhase(PhaseRolledBack))
	r.pool.neverWarm = false
	assertRetriedOnlyByHand(t, r, CauseWarmUpTimeout)
}

func TestCanaryBelowTheHitRateOfStableIsHeldThenRolledBack(t *testing.T) {
	r := &run{pool: newPool(t), spec: testSpec()}
	r.pool.canaryHitRate = warmHitRate / 2
	r.until(func(s State) bool { return !s.BelowStableSince.IsZero() })
	if r.state.Step != 2 || r.state.AppliedPercent != 10 {
		t.Errorf("held at step %d with %d%%, want step 2 with 10%%", r.state.Step, r.state.AppliedPercent)
	}
	stepStartedAt := r.state.StepStartedAt
	r.until(inPhase(PhaseRolledBack))
	if held := r.pool.now.Sub(stepStartedAt); held < r.spec.Steps[2].(Analyze).WarmUp.Timeout {
		t.Errorf("rolled back after %s, want %s", held, r.spec.Steps[2].(Analyze).WarmUp.Timeout)
	}
	if !r.state.BelowStableSince.IsZero() {
		t.Error("the hold outlived the rollback")
	}
	if n := countOf(r.events, "CanaryBelowStableHitRate"); n != 1 {
		t.Errorf("CanaryBelowStableHitRate reported %d times, want once", n)
	}
	r.pool.canaryHitRate = warmHitRate
	assertRetriedOnlyByHand(t, r, CauseWarmUpTimeout)
}

func TestHeldCanaryContinuesOnceItReachesTheHitRateOfStable(t *testing.T) {
	r := &run{pool: newPool(t), spec: testSpec()}
	r.pool.canaryHitRate = warmHitRate / 2
	r.until(func(s State) bool { return !s.BelowStableSince.IsZero() })
	r.pool.canaryHitRate = warmHitRate
	r.until(sampling(2))
	if !r.state.BelowStableSince.IsZero() {
		t.Error("the hold outlived the warm-up")
	}
	r.until(promoted)
}

func TestLowCanaryHitRateIsAccepted(t *testing.T) {
	r := &run{pool: newPool(t), spec: testSpec()}
	r.spec.Steps = r.spec.Steps[:3]
	latency := r.spec.Steps[2].(Analyze)
	latency.WarmUp.MinHitRatePercent = new(30)
	r.spec.Steps[2] = latency
	r.pool.canaryHitRate = warmHitRate / 2
	r.until(func(s State) bool { return promoted(s) || s.Phase == PhaseRolledBack })
	if !promoted(r.state) {
		t.Errorf("phase = %s, reason %q, want promoted", r.state.Phase, r.state.Reason)
	}
}

func TestCacheIsWarmedUpOncePerWeight(t *testing.T) {
	r := &run{pool: newPool(t), spec: testSpec()}
	r.spec.Steps = slices.Insert(r.spec.Steps, 3, r.spec.Steps[2])
	r.until(promoted)
	if n := countOf(r.events, "CanaryWarm"); n != 2 {
		t.Errorf("CanaryWarm reported %d times, want once for each of 2 weights", n)
	}
}

func TestWarmUpDoesNotShortenTheAnalysisTimeout(t *testing.T) {
	r := &run{pool: newPool(t), spec: testSpec()}
	r.until(sampling(2))
	if !r.state.StepStartedAt.Equal(r.state.WarmedAt) {
		t.Errorf("the timeout runs from %v, want the end of the warm-up %v", r.state.StepStartedAt, r.state.WarmedAt)
	}
}

func TestPauseStepWaits(t *testing.T) {
	r := &run{pool: newPool(t), spec: testSpec()}
	const pause = 25 * time.Minute
	r.spec.Steps = slices.Insert(r.spec.Steps, 1, Step(Pause(pause)))
	r.until(func(s State) bool { return s.Step == 1 })
	startedAt := r.pool.now
	r.until(func(s State) bool { return s.Step == 2 })
	if waited := r.pool.now.Sub(startedAt); waited != pause {
		t.Errorf("waited %s, want %s", waited, pause)
	}
	if r.state.AppliedPercent != 10 {
		t.Errorf("percent = %d after the pause, want 10", r.state.AppliedPercent)
	}
	r.until(promoted)
}

func assertRetriedOnlyByHand(t *testing.T, r *run, cause RollbackCause) {
	t.Helper()
	later := r.pool.now.Add(time.Hour)
	r.until(func(State) bool { return r.pool.now.After(later) })
	if r.state.Phase != PhaseRolledBack || r.state.RollbackCause != cause || r.state.Rejected != nil {
		t.Fatalf("phase = %s, cause = %s, rejected = %v; want RolledBack with cause %s and no rejection",
			r.state.Phase, r.state.RollbackCause, r.state.Rejected, cause)
	}
	r.spec.CanaryDeployment = "v1"
	r.until(inPhase(PhaseStable))
	r.spec.CanaryDeployment = "v2"
	r.until(promoted)
}

func TestRollbackCauseRejects(t *testing.T) {
	tests := map[RollbackCause]bool{
		CauseAborted:            true,
		CauseAckTimeout:         false,
		CauseAnalysisFailed:     true,
		CauseCanaryMissing:      true,
		CauseInsufficientData:   false,
		CauseProgressTimeout:    true,
		CauseSuperseded:         true,
		CauseWarmUpTimeout:      false,
		CauseRouterWarmUpFailed: false,
		CauseStableWarmUpFailed: false,
	}
	for cause, want := range tests {
		t.Run(string(cause), func(t *testing.T) {
			if got := cause.Rejects(); got != want {
				t.Errorf("Rejects() = %t, want %t", got, want)
			}
		})
	}
}

func TestFailedAnalysisIsNotRetriedByHand(t *testing.T) {
	r := &run{pool: newPool(t), spec: testSpec()}
	r.pool.canaryITL = 0.05
	r.until(inPhase(PhaseRolledBack))
	r.spec.CanaryDeployment = "v1"
	r.until(inPhase(PhaseStable))
	r.spec.CanaryDeployment = "v2"
	if outcome := r.tick(); outcome.State.Phase.Active() {
		t.Errorf("rejected version restarted in phase %s", outcome.State.Phase)
	}
}

func TestStableMustReturnToItsHitRateBeforeTheDisruption(t *testing.T) {
	tests := []struct {
		name       string
		restarted  int
		minPercent int
		want       Phase
	}{
		{"one_cold_pod_hardly_lowers_it", 1, 80, PhaseStable},
		{"two_cold_pods", 2, 80, PhaseRolledBack},
		{"all_pods_cold", 3, 80, PhaseRolledBack},
		{"lower_limit", 3, 30, PhaseStable},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			r := &run{pool: newPool(t), spec: testSpec()}
			r.spec.Limits.MinHitRatePercent = test.minPercent
			r.until(sampling(2))
			r.pool.restartedHitRate = warmHitRate / 2
			for i := range test.restarted {
				r.pool.restart(&r.pool.deployments["v1"].Pods[i])
			}
			r.until(func(s State) bool { return !s.Phase.Active() })
			if r.state.Phase != test.want {
				t.Errorf("phase = %s, want %s; events %v", r.state.Phase, test.want, r.events)
			}
		})
	}
}

func TestPauseStopsTheDisruptionTimeout(t *testing.T) {
	r := &run{pool: newPool(t), spec: testSpec()}
	r.until(sampling(2))
	r.pool.restart(&r.pool.deployments["v1"].Pods[0])
	r.until(func(s State) bool { return !s.DisruptedAt.IsZero() })
	r.spec.Paused = true
	r.until(func(s State) bool { return !s.PausedAt.IsZero() })
	r.pool.now = r.pool.now.Add(2 * r.spec.DisruptionTimeout)
	r.spec.Paused = false
	r.until(promoted)
}

func TestRestartWhilePausedHoldsAfterResuming(t *testing.T) {
	r := &run{pool: newPool(t), spec: testSpec()}
	r.until(func(s State) bool { return s.Step == 2 })
	r.spec.Paused = true
	r.until(func(s State) bool { return !s.PausedAt.IsZero() })
	r.pool.now = r.pool.now.Add(time.Hour)
	r.pool.restart(&r.pool.deployments["v1"].Pods[0])
	r.until(func(s State) bool { return !s.DisruptedAt.IsZero() })
	r.pool.now = r.pool.now.Add(time.Minute)
	r.spec.Paused = false
	r.until(func(s State) bool { return s.PausedAt.IsZero() })
	if !r.state.DisruptedAt.Equal(r.pool.now) {
		t.Errorf("the hold began at %v, want the moment of resuming %v", r.state.DisruptedAt, r.pool.now)
	}
	r.until(promoted)
}

func TestCanaryGetsNoTrafficUntilStableIsWarm(t *testing.T) {
	tests := map[string]struct {
		prepare func(*pool)
		held    time.Duration
	}{
		"warm":      {func(*pool) {}, 0},
		"restarted": {func(p *pool) { p.restart(&p.deployments["v1"].Pods[0]) }, warmUpTime},
	}
	for name, test := range tests {
		t.Run(name, func(t *testing.T) {
			r := &run{pool: newPool(t), spec: testSpec()}
			test.prepare(r.pool)
			r.until(func(s State) bool { return s.DisruptedAt.IsZero() && s.Phase == PhasePreparing })
			held := r.pool.now.Sub(start)
			if held < test.held || held > test.held+r.spec.plateauTime() {
				t.Errorf("held for %s, want %s and at most %s to see the plateau", held, test.held, r.spec.plateauTime())
			}
			if replicas := r.pool.deployments["v2"].Replicas; replicas != 0 {
				t.Errorf("canary replicas = %d before stable was warm", replicas)
			}
			r.until(promoted)
		})
	}
}

func TestRolloutWithoutStableTrafficDoesNotStart(t *testing.T) {
	r := &run{pool: newPool(t), spec: testSpec()}
	r.pool.requests = 1
	r.until(inPhase(PhaseRolledBack))
	if slices.Contains(r.events, "WeightSet") {
		t.Error("the canary got traffic")
	}
	r.pool.requests = 100
	assertRetriedOnlyByHand(t, r, CauseStableWarmUpFailed)
}

func TestHoldForALowHitRateEndsOnceTheCanaryCatchesUp(t *testing.T) {
	r := &run{pool: newPool(t), spec: testSpec()}
	r.until(sampling(2))
	r.pool.canaryHitRate, r.pool.canaryTTFT = warmHitRate/2, 0.5
	r.until(func(s State) bool { return s.Inconclusive == 3 })
	if r.state.Step != 2 || r.state.Samples != 0 || r.state.BelowStableSince.IsZero() {
		t.Errorf("state = %+v, want step 2 held with inconclusive samples only", r.state)
	}
	if n := countOf(r.events, "CanaryBelowStableHitRate"); n != 1 {
		t.Errorf("CanaryBelowStableHitRate reported %d times, want once", n)
	}
	r.pool.canaryHitRate, r.pool.canaryTTFT = warmHitRate, 0.1
	r.until(func(s State) bool { return s.Samples == 1 })
	if !r.state.BelowStableSince.IsZero() || r.state.Inconclusive != 0 || r.state.Failures != 0 {
		t.Errorf("state = %+v, want the hold to end with the first passed sample", r.state)
	}
	r.until(promoted)
}

func TestSlowFirstTokenAtALowHitRateRejectsNothing(t *testing.T) {
	r := &run{pool: newPool(t), spec: testSpec()}
	r.until(sampling(2))
	r.pool.canaryHitRate, r.pool.canaryTTFT = warmHitRate/2, 0.5
	r.until(func(s State) bool { return !s.BelowStableSince.IsZero() })
	heldSince := r.state.BelowStableSince
	r.until(inPhase(PhaseRolledBack))
	if held := r.pool.now.Sub(heldSince); held < r.spec.Steps[2].(Analyze).WarmUp.Timeout {
		t.Errorf("rolled back after %s, want %s", held, r.spec.Steps[2].(Analyze).WarmUp.Timeout)
	}
	if slices.Contains(r.events, "AnalysisSampleFailed") {
		t.Error("a slow first token failed a sample despite the low hit rate")
	}
	r.pool.canaryHitRate, r.pool.canaryTTFT = warmHitRate, 0.1
	assertRetriedOnlyByHand(t, r, CauseWarmUpTimeout)
}

func TestPauseStopsTheTimeoutOfALowHitRate(t *testing.T) {
	r := &run{pool: newPool(t), spec: testSpec()}
	r.until(sampling(2))
	r.pool.canaryHitRate, r.pool.canaryTTFT = warmHitRate/2, 0.5
	r.until(func(s State) bool { return !s.BelowStableSince.IsZero() })
	r.spec.Paused = true
	r.until(func(s State) bool { return !s.PausedAt.IsZero() })
	r.pool.now = r.pool.now.Add(2 * r.spec.Steps[2].(Analyze).WarmUp.Timeout)
	r.spec.Paused = false
	r.until(func(s State) bool { return s.Inconclusive == 3 })
	if r.state.Phase != PhaseProgressing {
		t.Errorf("phase = %s, want %s", r.state.Phase, PhaseProgressing)
	}
	r.pool.canaryHitRate, r.pool.canaryTTFT = warmHitRate, 0.1
	r.until(promoted)
}

func TestProtectionFollowsTheRollout(t *testing.T) {
	r := &run{pool: newPool(t), spec: testSpec()}
	assert := func(v1, v2 Protection) {
		t.Helper()
		r.tick()
		if r.pool.protected["v1"] != v1 || r.pool.protected["v2"] != v2 {
			t.Errorf("phase %s: protected = %+v, want v1 %+v and v2 %+v", r.state.Phase, r.pool.protected, v1, v2)
		}
	}
	none, template, all := Protection{}, Protection{TemplateChange: true}, Protection{Deletion: true, TemplateChange: true}
	r.until(inPhase(PhaseStable))
	assert(all, none)
	r.until(inPhase(PhaseProgressing))
	assert(all, template)
	r.until(inPhase(PhaseSwitching))
	assert(template, all)
	r.until(promoted)
	assert(none, all)
}

func TestRemovedProtectionReturnsWithTheNextRollout(t *testing.T) {
	r := &run{pool: newPool(t), spec: testSpec()}
	r.spec.CanaryDeployment = "v1"
	r.until(func(s State) bool { return len(s.Protected) > 0 })
	delete(r.pool.protected, "v1")
	later := r.pool.now.Add(time.Hour)
	r.until(func(State) bool { return r.pool.now.After(later) })
	if _, protected := r.pool.protected["v1"]; protected {
		t.Error("a mark removed by hand was set again")
	}
	r.spec.CanaryDeployment = "v2"
	r.until(inPhase(PhaseProgressing))
	if _, protected := r.pool.protected["v1"]; !protected {
		t.Error("stable is not protected during the next rollout")
	}
}

func countOf(events []string, reason string) int {
	count := 0
	for _, event := range events {
		if event == reason {
			count++
		}
	}
	return count
}

func TestStepsHashSurvivesAnUpgrade(t *testing.T) {
	spec := testSpec()
	spec.Steps = append(spec.Steps, Pause(10*time.Minute))
	if got, want := spec.stepsHash(), "7b0988d00bbf0eff"; got != want {
		t.Errorf("hash = %s, want %s: another one restarts the steps of running rollouts", got, want)
	}
}

func TestChangedStepsRestart(t *testing.T) {
	r := &run{pool: newPool(t), spec: testSpec()}
	r.until(func(s State) bool { return s.Step == 3 })
	r.spec.Steps[0] = SetWeight(5)
	r.until(func(s State) bool { return s.AppliedPercent == 5 })
	r.until(promoted)
}

func TestHistoryIsPrunedOnlyWhenConfigured(t *testing.T) {
	for _, keep := range []int{-1, 0} {
		t.Run(fmt.Sprintf("keep_%d", keep), func(t *testing.T) {
			r := &run{pool: newPool(t), spec: testSpec()}
			if keep >= 0 {
				r.spec.KeepHistory = &keep
			}
			r.until(promoted)
			r.tick()
			if deleted := slices.Contains(r.pool.deleted, "v1"); deleted != (keep == 0) {
				t.Errorf("deleted = %v with keep %d", r.pool.deleted, keep)
			}
		})
	}
}

func TestReturnToARetiredVersion(t *testing.T) {
	r := &run{pool: newPool(t), spec: testSpec()}
	r.until(promoted)
	r.spec.CanaryDeployment = "v1"
	r.until(func(s State) bool { return s.Phase == PhaseStable && s.Stable.Version == "1" })
	if len(r.state.History) != 1 || r.state.History[0].Version != "2" {
		t.Errorf("history = %v, want only version 2", r.state.History)
	}
}

func TestSourceOfAVersionIsShown(t *testing.T) {
	r := &run{pool: newPool(t), spec: testSpec()}
	stable, canary := r.pool.deployments["v1"], r.pool.deployments["v2"]
	stable.SourceCommit, canary.SourceCommit, canary.ImageTag = "aaa", "bbb", "v2.0"
	r.until(promoted)
	want := map[string]string{
		"StableAdopted":  "Deployment v1 is stable: version 1 (commit aaa)",
		"RolloutStarted": "rolling out version 2 (commit bbb, image tag v2.0) over version 1 (commit aaa)",
		"Promoted":       "version 2 (commit bbb, image tag v2.0) replaced version 1 (commit aaa)",
	}
	for reason, message := range want {
		if got := r.messages[reason]; got != message {
			t.Errorf("%s = %q, want %q", reason, got, message)
		}
	}

	canary.SourceCommit = "ccc"
	outcome := r.tick()
	if got := outcome.State; got.Phase != PhaseStable || got.Stable.SourceCommit != "ccc" {
		t.Errorf("phase %s with commit %s, want Stable with the new commit", got.Phase, got.Stable.SourceCommit)
	}
}

func TestSourceOfAVersionDecidesNothing(t *testing.T) {
	changeSource := func(r *run) {
		r.pool.deployments["v2"].SourceCommit, r.pool.deployments["v2"].ImageTag = "new", "new"
	}
	t.Run("during_a_rollout", func(t *testing.T) {
		r := &run{pool: newPool(t), spec: testSpec()}
		r.until(inPhase(PhaseProgressing))
		changeSource(r)
		r.until(promoted)
	})
	degradations := map[RollbackCause]func(*pool){
		CauseAnalysisFailed: func(p *pool) { p.canaryErrors = 0.5 },
		CauseWarmUpTimeout:  func(p *pool) { p.canaryHitRate = warmHitRate / 2 },
	}
	for cause, degrade := range degradations {
		t.Run("after_"+string(cause), func(t *testing.T) {
			r := &run{pool: newPool(t), spec: testSpec()}
			degrade(r.pool)
			r.until(inPhase(PhaseRolledBack))
			changeSource(r)
			if got := r.tick().State; got.Phase != PhaseRolledBack || got.RollbackCause != cause {
				t.Errorf("phase %s with cause %s, want RolledBack with cause %s", got.Phase, got.RollbackCause, cause)
			}
		})
	}
}

func TestVersionEqualToStableStartsNoRollout(t *testing.T) {
	r := &run{pool: newPool(t), spec: testSpec()}
	r.pool.deployments["v2"].Version = "1"
	r.until(inPhase(PhaseStable))
	outcome := r.tick()
	if outcome.State.Phase != PhaseStable || outcome.State.Canary != nil || outcome.Blocked || len(outcome.Events) != 0 {
		t.Errorf("outcome = %+v, want an idle stable version", outcome)
	}
}

func TestAmbiguousStableIsNotAdopted(t *testing.T) {
	r := &run{pool: newPool(t), spec: testSpec()}
	r.pool.deployments["other"] = &Deployment{Name: "other", Version: "0", Replicas: 1}
	if outcome := r.tick(); !outcome.Blocked || outcome.State.Stable != nil {
		t.Fatalf("adopted %v with two candidates", outcome.State.Stable)
	}
	r.pool.deployments["v1"].Pods[0].Class = ClassStable
	if outcome := r.tick(); outcome.State.Stable == nil || outcome.State.Stable.Deployment != "v1" {
		t.Errorf("stable = %v, want v1", outcome.State.Stable)
	}
}

func TestStepValidation(t *testing.T) {
	analyze := func(check string, warmUp WarmUp) Analyze {
		return Analyze{Check: check, WarmUp: warmUp, Interval: time.Minute, Count: 3, Timeout: time.Hour}
	}
	warmUp := WarmUp{Timeout: 10 * time.Minute, MinHitRatePercent: new(0)}
	short := analyze("Health", WarmUp{})
	short.Timeout = 3 * time.Minute
	tests := map[string]struct {
		steps []Step
		want  string
	}{
		"cache_sensitive":                  {[]Step{SetWeight(10), analyze("Latency", warmUp)}, ""},
		"not_cache_sensitive":              {[]Step{SetWeight(10), analyze("Health", WarmUp{})}, ""},
		"warm_up_shorter_than_a_plateau":   {[]Step{SetWeight(10), analyze("Latency", WarmUp{Timeout: time.Minute})}, "steps[1]: analyze.warmUp.timeout"},
		"no_minimum_hit_rate":              {[]Step{SetWeight(10), analyze("Latency", WarmUp{Timeout: time.Hour})}, "minHitRatePercent is required"},
		"analysis_without_stable_traffic":  {[]Step{SetWeight(100), analyze("Health", WarmUp{})}, "no stable traffic"},
		"analysis_without_canary_traffic":  {[]Step{analyze("Health", WarmUp{})}, "earlier setWeight"},
		"timeout_shorter_than_the_samples": {[]Step{SetWeight(10), short}, "analyze.timeout"},
		"pause":                            {[]Step{SetWeight(10), Pause(time.Minute)}, ""},
		"negative_pause":                   {[]Step{SetWeight(10), Pause(-time.Minute)}, "pause must be positive"},
		"empty_step":                       {[]Step{nil}, "one of setWeight, pause, analyze"},
	}
	for name, test := range tests {
		t.Run(name, func(t *testing.T) {
			spec := testSpec()
			spec.Steps = test.steps
			assertProblem(t, spec.Validate(), test.want)
		})
	}
}

// assertProblem wants no error if want is empty.
func assertProblem(t *testing.T, err error, want string) {
	t.Helper()
	if want == "" && err != nil || want != "" && (err == nil || !strings.Contains(err.Error(), want)) {
		t.Errorf("error = %v, want %q", err, want)
	}
}

func TestReplacementValidation(t *testing.T) {
	tests := map[string]struct {
		change func(*Spec)
		want   string
	}{
		"no_pod_left_to_serve":             {func(s *Spec) { s.StableReplicas, s.Replacement.MaxSurge = 1, 0 }, "maxSurge 0"},
		"timeout_shorter_than_a_plateau":   {func(s *Spec) { s.Replacement.WarmUpTimeout = time.Minute }, "warmUpTimeout"},
		"timeout_shorter_than_the_samples": {func(s *Spec) { s.Replacement.HealthCheck.Timeout = time.Minute }, "healthCheck.timeout"},
	}
	for name, test := range tests {
		t.Run(name, func(t *testing.T) {
			spec := testSpec()
			test.change(&spec)
			assertProblem(t, spec.Validate(), test.want)
		})
	}
}

func TestShareDeviationIsReportedOncePerShare(t *testing.T) {
	r := &run{pool: newPool(t), spec: testSpec()}
	r.pool.observedShare = 0.9
	r.until(promoted)
	if n := countOf(r.events, "ShareDeviates"); n != 3 {
		t.Errorf("ShareDeviates reported %d times, want once for 0, 1, and 2 whole pods", n)
	}
	if slices.Contains(r.events, "AnalysisSampleFailed") || slices.Contains(r.events, "AnalysisInconclusive") {
		t.Errorf("events = %v, want no failed or inconclusive samples", r.events)
	}
}

func TestShareIsNotRecordedWithoutEnoughTraffic(t *testing.T) {
	r := &run{pool: newPool(t), spec: testSpec()}
	r.until(func(s State) bool { return s.Step == 1 })
	r.pool.requests, r.pool.observedShare = 1, 0.9
	r.until(func(s State) bool { return s.Inconclusive == 3 })
	if r.state.ObservedShare != nil || slices.Contains(r.events, "ShareDeviates") {
		t.Errorf("share = %v, events %v; want neither a share nor a warning", r.state.ObservedShare, r.events)
	}
	r.pool.requests = 100
	r.until(func(s State) bool { return s.Samples == 1 })
	if !slices.Contains(r.events, "ShareDeviates") {
		t.Error("the deviation is not reported once there is enough traffic")
	}
}
