//go:build e2e

package e2e

import (
	"fmt"
	"strings"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"llm-d-rollout/api/v1alpha1"
	"llm-d-rollout/test/internal/testkube"
)

// Steps of testdata/canary.yaml.
const (
	firstLatencyCheck = 2
	lastLatencyCheck  = 4
)

var chats = workload{replicas: 2, canaryCache: ampleCache, turns: 5, tenantPrefix: evenTenants}

func fourPods(w workload) workload {
	w.replicas = 4
	return w
}

func TestRollouts(t *testing.T) {
	shared := testkube.Namespace{T: t, Kube: kube}
	shared.CreateFromFile("testdata/prometheus.yaml")

	t.Run("healthy_cold_canary_is_promoted", testPromotion)
	t.Run("promotion_without_a_surge", testPromotionWithoutSurge)
	t.Run("canary_that_degrades_between_replacements_is_rolled_back", testRollbackMidReplacement)
	t.Run("rollback_without_a_rejection_keeps_the_capacity", testGradualRollback)
	t.Run("slow_canary_is_rolled_back", func(t *testing.T) {
		testRollback(t, "slow", `{"latencies":{"inter-token-latency":"15ms"}}`, "itlP95")
	})
	t.Run("canary_with_a_slow_first_token_is_rolled_back", func(t *testing.T) {
		testRollback(t, "slow-first-token", `{"latencies":{"prefill-overhead":"100ms"}}`, "ttft")
	})
	t.Run("failing_canary_is_rolled_back", func(t *testing.T) {
		testRollback(t, "errors", `{"failure-injection-rate":40,"failure-types":["server_error"]}`, "errorRate")
	})
	t.Run("replaced_stable_pod_holds_the_rollout_until_warm", func(t *testing.T) {
		// By then the other stable pod has all tenants cached and keeps them.
		slowStart := chats
		slowStart.stableReadyDelay = time.Minute
		testStableDisruption(t, "stable-replaced", slowStart, func(p *pool, pod corev1.Pod) { p.deletePod(pod) })
	})
	t.Run("crashed_stable_container_holds_the_rollout_until_warm", func(t *testing.T) {
		testStableDisruption(t, "stable-crashed", chats, func(p *pool, pod corev1.Pod) { p.crashContainer(pod, "sim") })
	})
	t.Run("router_restarts_do_not_fail_a_healthy_canary", testRouterRestarts)
	t.Run("rollout_without_traffic_is_held", func(t *testing.T) {
		testTrafficGap(t, "traffic-gap", 0)
	})
	t.Run("low_traffic_is_inconclusive", func(t *testing.T) {
		testTrafficGap(t, "low-traffic", 1)
	})
	t.Run("rollout_without_traffic_is_rolled_back_at_the_timeout", testAnalysisTimeout)
	t.Run("uneven_tenants_do_not_fail_a_healthy_canary", testUnevenTenants)
	t.Run("canary_that_outgrows_its_cache_is_held_until_it_recovers", testHitRateGap)
	t.Run("canary_that_stays_below_the_hit_rate_is_not_rejected", testHitRateGapTimeout)
	t.Run("rollback_finishes_without_the_router", testUnacknowledgedRollback)
	t.Run("canary_with_a_small_cache_is_retried_in_a_larger_pool", testRetryAfterWarmUpTimeout)
}

func testPromotion(t *testing.T) {
	t.Parallel()
	p := newPool(t, "healthy", fourPods(chats))
	observed := p.observeReplacement()
	p.StartRollout("sim-v2")
	p.WaitForStatus(10*time.Minute, func(s v1alpha1.InferenceCanaryStatus) bool { return s.Replacement == "WarmingUp" })
	p.killController()
	p.WaitForPhase(10*time.Minute, "Promoting")
	p.killController()
	p.WaitForStatus(10*time.Minute, promoted)

	observed.assert(5, 4, 1)
	p.AssertReplicas(map[string]int32{"sim-v1": 0, "sim-v2": 4})
	p.assertStrayUnused("v2")
	p.AssertNoEvent("RouterNotFound")
	p.AssertNoEvent("AnalysisSampleFailed")
	p.AssertNoEvent("StableDisrupted")
	if p.load.newDocuments.Load() == 0 {
		t.Error("the load sent no new documents")
	}
	if p.load.served("v2") == 0 {
		t.Error("the promoted version served nothing")
	}
	p.assertNoFailures()
}

func testPromotionWithoutSurge(t *testing.T) {
	t.Parallel()
	p := newPool(t, "no-surge", fourPods(chats))
	p.UpdateSpec(func(s *v1alpha1.InferenceCanarySpec) { s.Replacement.MaxSurge = new(int32(0)) })
	observed := p.observeReplacement()
	p.StartRollout("sim-v2")
	p.WaitForStatus(20*time.Minute, promoted)

	observed.assert(4, 3, 1)
	p.AssertReplicas(map[string]int32{"sim-v1": 0, "sim-v2": 4})
	p.assertNoFailures()
}

func testRollbackMidReplacement(t *testing.T) {
	t.Parallel()
	p := newPool(t, "mid-replacement", fourPods(chats))
	p.StartRollout("sim-v2")
	p.WaitForStatus(18*time.Minute, func(s v1alpha1.InferenceCanaryStatus) bool {
		return s.Phase == "Promoting" && s.CanaryReplicas == 3 && s.StableReplicas == 1 && s.Replacement == "WarmingUp"
	})
	p.reconfigureSimulators("v2", `{"latencies":{"inter-token-latency":"15ms"}}`)
	p.WaitForPhase(8*time.Minute, "RolledBack")
	if status := p.Status(); status.RollbackCause != "AnalysisFailed" {
		t.Errorf("cause = %s, want AnalysisFailed", status.RollbackCause)
	}
	p.AssertReplicas(map[string]int32{"sim-v1": 4, "sim-v2": 0})
	p.waitForDeployment("sim-v1")
	p.assertNoFailures()
}

func testGradualRollback(t *testing.T) {
	t.Parallel()
	p := newPool(t, "gradual-rollback", fourPods(chats))
	const healthCheck = 1
	p.UpdateSpec(func(s *v1alpha1.InferenceCanarySpec) {
		analyze := s.Steps[1]
		analyze.Analyze.Timeout = metav1.Duration{Duration: 2 * time.Minute}
		s.Steps = []v1alpha1.Step{{SetWeight: new(int32(75))}, analyze}
	})
	observed := p.observeReplacement()
	p.StartRollout("sim-v2")
	p.WaitForStatus(15*time.Minute, reached(healthCheck))
	p.load.active.Store(1)
	p.WaitForPhase(8*time.Minute, "RolledBack")

	observed.assert(5, 4, 0)
	if status := p.Status(); status.RollbackCause != "InsufficientData" || status.Rejected != nil {
		t.Errorf("cause = %s, rejected = %v; want InsufficientData without a rejection", status.RollbackCause, status.Rejected)
	}
	p.AssertReplicas(map[string]int32{"sim-v1": 4, "sim-v2": 0})
	p.AssertNoEvent("RollbackNotAcknowledged")
	p.assertNoFailures()
}

func promoted(s v1alpha1.InferenceCanaryStatus) bool {
	return s.Phase == "Stable" && s.Stable.Version == "v2"
}

func testRetryAfterWarmUpTimeout(t *testing.T) {
	t.Parallel()
	p := newPool(t, "small-cache", workload{replicas: 2, canaryCache: tightCache, turns: 1, tenantPrefix: evenTenants})
	p.UpdateSpec(func(s *v1alpha1.InferenceCanarySpec) {
		// Random documents make the hit rate of a full cache noisy.
		s.Analysis.WarmUpTolerancePercent = new(int32(10))
		// At 20% one pod could cache the documents of all its tenants.
		s.Steps[0].SetWeight = new(int32(50))
		s.Steps[firstLatencyCheck].Analyze.WarmUp.Timeout = metav1.Duration{Duration: 3 * time.Minute}
	})
	p.StartRollout("sim-v2")
	p.WaitForStatus(6*time.Minute, func(s v1alpha1.InferenceCanaryStatus) bool { return s.BelowStableSince != nil })
	p.WaitForEvent("CanaryBelowStableHitRate")
	p.WaitForPhase(4*time.Minute, "RolledBack")
	if status := p.Status(); status.RollbackCause != "WarmUpTimeout" || status.Rejected != nil {
		t.Fatalf("cause = %s, rejected = %v; want WarmUpTimeout without a rejection", status.RollbackCause, status.Rejected)
	}
	p.AssertReplicas(map[string]int32{"sim-v1": 2, "sim-v2": 0})

	p.StartRollout("sim-v1")
	p.WaitForPhase(time.Minute, "Stable")
	p.UpdateSpec(func(s *v1alpha1.InferenceCanarySpec) {
		s.StableReplicas = 4
		s.Canary.DeploymentRef.Name = "sim-v2"
	})
	p.WaitForStatus(15*time.Minute, promoted)
	p.AssertReplicas(map[string]int32{"sim-v1": 0, "sim-v2": 4})
	p.assertNoFailures()
}

func reached(step int32) func(v1alpha1.InferenceCanaryStatus) bool {
	return func(s v1alpha1.InferenceCanaryStatus) bool { return s.CurrentStep >= step }
}

// warmedUp also holds after the step: another share resets the warm-up.
func warmedUp(step int32) func(v1alpha1.InferenceCanaryStatus) bool {
	return func(s v1alpha1.InferenceCanaryStatus) bool {
		return s.CurrentStep > step || s.CurrentStep == step && s.WarmedAt != nil
	}
}

func testRouterRestarts(t *testing.T) {
	t.Parallel()
	p := newPool(t, "router-restarts", chats)
	router := client.MatchingLabels{"llm-d-router-standalone": "router-epp"}
	p.StartRollout("sim-v2")
	p.WaitForStatus(10*time.Minute, warmedUp(firstLatencyCheck))
	p.deletePod(p.anyPod(router), client.GracePeriodSeconds(0))
	p.waitForRouterHold()
	p.WaitForStatus(10*time.Minute, warmedUp(lastLatencyCheck))
	p.crashContainer(p.anyPod(router), "epp")
	p.waitForRouterHold()
	p.WaitForStatus(10*time.Minute, promoted)
	p.AssertReplicas(map[string]int32{"sim-v1": 0, "sim-v2": 2})
}

func (p *pool) waitForRouterHold() {
	p.T.Helper()
	p.WaitForStatus(2*time.Minute, func(s v1alpha1.InferenceCanaryStatus) bool {
		paused := meta.FindStatusCondition(s.Conditions, "Paused")
		return s.RouterRestartedAt != nil && paused != nil && paused.Reason == "RouterRestarted"
	})
	p.WaitForEvent("RouterRestarted")
	p.WaitForStatus(8*time.Minute, func(s v1alpha1.InferenceCanaryStatus) bool { return s.RouterRestartedAt == nil })
	p.WaitForEvent("RouterWarm")
	if status := p.Status(); status.Phase != "Progressing" {
		p.T.Fatalf("phase after the router restart = %s (%s), want Progressing", status.Phase, status.Reason)
	}
}

func testTrafficGap(t *testing.T, namespace string, activeSessions int32) {
	t.Parallel()
	p := newPool(t, namespace, chats)
	p.StartRollout("sim-v2")
	p.WaitForStatus(10*time.Minute, warmedUp(firstLatencyCheck))
	p.load.active.Store(activeSessions)
	p.WaitForStatus(5*time.Minute, func(s v1alpha1.InferenceCanaryStatus) bool {
		return strings.Contains(s.Message, "needs 20 requests per version")
	})
	p.WaitForStatus(3*time.Minute, func(s v1alpha1.InferenceCanaryStatus) bool {
		paused := meta.FindStatusCondition(s.Conditions, "Paused")
		return s.Samples.Inconclusive >= 3 && paused != nil && paused.Reason == "InsufficientData"
	})
	p.WaitForEvent("AnalysisInconclusive")
	if status := p.Status(); status.CurrentStep != firstLatencyCheck || status.AppliedPercent != 20 {
		t.Errorf("held at step %d with %d%%, want step %d with 20%%", status.CurrentStep, status.AppliedPercent, firstLatencyCheck)
	}
	p.load.active.Store(sessions)
	p.WaitForStatus(12*time.Minute, promoted)
	p.AssertReplicas(map[string]int32{"sim-v1": 0, "sim-v2": 2})
	p.AssertNoEvent("AnalysisSampleFailed")
}

func testAnalysisTimeout(t *testing.T) {
	t.Parallel()
	p := newPool(t, "analysis-timeout", chats)
	p.UpdateSpec(func(s *v1alpha1.InferenceCanarySpec) {
		s.Steps[firstLatencyCheck].Analyze.Timeout = metav1.Duration{Duration: 2 * time.Minute}
	})
	p.StartRollout("sim-v2")
	p.WaitForStatus(10*time.Minute, warmedUp(firstLatencyCheck))
	p.load.active.Store(0)
	p.WaitForPhase(5*time.Minute, "RolledBack")
	if status := p.Status(); status.RollbackCause != "InsufficientData" || status.Rejected != nil {
		t.Errorf("cause = %s, rejected = %v; want InsufficientData without a rejection", status.RollbackCause, status.Rejected)
	}
	p.AssertReplicas(map[string]int32{"sim-v1": 2, "sim-v2": 0})
}

func testUnevenTenants(t *testing.T) {
	t.Parallel()
	p := newPool(t, "uneven-tenants", workload{replicas: 2, canaryCache: ampleCache, turns: 5, tenantPrefix: "tenant-"})
	p.StartRollout("sim-v2")
	p.WaitForStatus(20*time.Minute, promoted)
	p.WaitForEvent("ShareDeviates")
	p.AssertNoEvent("AnalysisSampleFailed")
	p.AssertReplicas(map[string]int32{"sim-v1": 0, "sim-v2": 2})
}

func outgrowCanaryCache(t *testing.T, namespace string, warmUpTimeout time.Duration) *pool {
	t.Helper()
	p := newPool(t, namespace, workload{replicas: 4, canaryCache: tightCache, turns: 1, tenantPrefix: evenTenants})
	p.UpdateSpec(func(s *v1alpha1.InferenceCanarySpec) {
		// Random documents make the hit rate of a full cache noisy.
		s.Analysis.WarmUpTolerancePercent = new(int32(10))
		s.Steps[firstLatencyCheck].Analyze.WarmUp.Timeout = metav1.Duration{Duration: warmUpTimeout}
		// Samples pass until stable has cached the new documents, because TTFT is
		// as slow there. The check must not finish before that.
		s.Steps[firstLatencyCheck].Analyze.Count = 15
	})
	p.StartRollout("sim-v2")
	p.WaitForStatus(10*time.Minute, warmedUp(firstLatencyCheck))
	p.load.documents.Store(5)
	return p
}

func testHitRateGap(t *testing.T) {
	t.Parallel()
	p := outgrowCanaryCache(t, "hit-rate-gap", 8*time.Minute)
	p.WaitForStatus(5*time.Minute, func(s v1alpha1.InferenceCanaryStatus) bool {
		paused := meta.FindStatusCondition(s.Conditions, "Paused")
		return s.Samples.Inconclusive >= 3 && paused != nil && paused.Reason == "CanaryBelowStableHitRate"
	})
	p.WaitForEvent("CanaryBelowStableHitRate")
	if status := p.Status(); status.CurrentStep != firstLatencyCheck || status.AppliedPercent != 20 {
		t.Errorf("held at step %d with %d%%, want step %d with 20%%", status.CurrentStep, status.AppliedPercent, firstLatencyCheck)
	}
	p.load.documents.Store(1)
	p.WaitForStatus(17*time.Minute, promoted)
	p.AssertReplicas(map[string]int32{"sim-v1": 0, "sim-v2": 4})
	p.AssertNoEvent("AnalysisSampleFailed")
}

func testHitRateGapTimeout(t *testing.T) {
	t.Parallel()
	p := outgrowCanaryCache(t, "hit-rate-timeout", 3*time.Minute)
	p.WaitForPhase(8*time.Minute, "RolledBack")
	if status := p.Status(); status.RollbackCause != "WarmUpTimeout" || status.Rejected != nil || status.CurrentStep != firstLatencyCheck {
		t.Errorf("cause = %s, rejected = %v at step %d; want WarmUpTimeout without a rejection at step %d",
			status.RollbackCause, status.Rejected, status.CurrentStep, firstLatencyCheck)
	}
	p.AssertNoEvent("AnalysisSampleFailed")
	p.AssertReplicas(map[string]int32{"sim-v1": 4, "sim-v2": 0})
}

func testUnacknowledgedRollback(t *testing.T) {
	t.Parallel()
	p := newPool(t, "router-stuck", chats)
	p.StartRollout("sim-v2")
	p.WaitForStatus(5*time.Minute, reached(firstLatencyCheck))
	p.blockRouterReloads()
	p.UpdateSpec(func(s *v1alpha1.InferenceCanarySpec) { s.Abort = true })
	p.WaitForPhase(5*time.Minute, "RolledBack")
	p.WaitForEvent("RollbackNotAcknowledged")
	p.AssertReplicas(map[string]int32{"sim-v1": 2, "sim-v2": 0})

	served := p.load.served("v1")
	testkube.WaitFor(t, time.Minute, func() error {
		if now := p.load.served("v1"); now < served+500 {
			return fmt.Errorf("stable served %d requests after the rollback, errors: %v", now-served, p.load.failures())
		}
		return nil
	})
}

func testStableDisruption(t *testing.T, namespace string, w workload, disrupt func(*pool, corev1.Pod)) {
	t.Parallel()
	p := newPool(t, namespace, w)
	p.StartRollout("sim-v2")
	p.WaitForStatus(5*time.Minute, reached(firstLatencyCheck))
	disrupt(p, p.anyPod(client.MatchingLabels{"revision": "v1"}))
	p.WaitForStatus(time.Minute, func(s v1alpha1.InferenceCanaryStatus) bool { return s.DisruptedAt != nil })
	p.WaitForStatus(10*time.Minute, func(s v1alpha1.InferenceCanaryStatus) bool { return s.DisruptedAt == nil })
	p.WaitForEvent("StableDisrupted")
	p.WaitForStatus(12*time.Minute, promoted)
	p.AssertReplicas(map[string]int32{"sim-v1": 0, "sim-v2": 2})
}

func testRollback(t *testing.T, namespace, degradation, signal string) {
	t.Parallel()
	p := newPool(t, namespace, chats)
	p.StartRollout("sim-v2")
	p.WaitForStatus(10*time.Minute, reached(lastLatencyCheck))
	p.reconfigureSimulators("v2", degradation)
	p.WaitForPhase(5*time.Minute, "RolledBack")

	p.AssertReplicas(map[string]int32{"sim-v1": 2, "sim-v2": 0})
	p.assertStrayUnused("v1")
	p.WaitForEvent("AnalysisFailed")
	if status := p.Status(); !strings.Contains(status.Reason, signal) || status.Rejected == nil || status.Rejected.Version != "v2" {
		t.Errorf("reason = %q, rejected = %v; want %s and version v2", status.Reason, status.Rejected, signal)
	}
}
