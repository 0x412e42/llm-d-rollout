//go:build e2e

package e2e

import (
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"llm-d-rollout/api/v1alpha1"
	"llm-d-rollout/test/internal/testkube"
)

// degradeAtStep is the wait before the last analysis in testdata/canary.yaml.
const degradeAtStep = 5

var chats = workload{canaryCache: ampleCache, turns: 5}

func TestRollouts(t *testing.T) {
	cluster := testkube.Namespace{T: t, Kube: kube}
	cluster.CreateFromFile("testdata/prometheus.yaml")

	t.Run("healthy_cold_canary_is_promoted", testPromotion)
	t.Run("slow_canary_is_rolled_back", func(t *testing.T) {
		testRollback(t, "slow", `{"latencies":{"inter-token-latency":"15ms"}}`)
	})
	t.Run("failing_canary_is_rolled_back", func(t *testing.T) {
		testRollback(t, "errors", `{"failure-injection-rate":40,"failure-types":["server_error"]}`)
	})
	t.Run("canary_with_a_small_cache_is_retried_with_more_replicas", testRetryAfterWarmUpTimeout)
}

func testPromotion(t *testing.T) {
	t.Parallel()
	p := newPool(t, "healthy", chats)
	p.StartRollout("sim-v2")
	p.WaitForPhase(10*time.Minute, "ScalingUp", "Switching", "Draining")
	p.killController()
	p.WaitForStatus(4*time.Minute, promoted)

	p.AssertReplicas(map[string]int32{"sim-v1": 0, "sim-v2": 2})
	p.assertStrayUnused("v2")
	if p.load.served("v2") == 0 {
		t.Error("the promoted version served nothing")
	}
	if failures := p.load.failures(); len(failures) > 0 {
		t.Errorf("client requests failed: %v", failures)
	}
}

func promoted(s v1alpha1.InferenceCanaryStatus) bool {
	return s.Phase == "Stable" && s.Stable.Version == "v2"
}

func testRetryAfterWarmUpTimeout(t *testing.T) {
	t.Parallel()
	p := newPool(t, "small-cache", workload{canaryCache: tightCache, turns: 1})
	p.UpdateSpec(func(s *v1alpha1.InferenceCanarySpec) {
		// Random documents make the hit rate of a full cache noisy.
		s.Analysis.WarmUpTolerancePercent = new(int32(10))
		s.Steps[2].WaitFor.Timeout = metav1.Duration{Duration: 3 * time.Minute}
	})
	p.StartRollout("sim-v2")
	p.WaitForStatus(6*time.Minute, func(s v1alpha1.InferenceCanaryStatus) bool { return s.BelowStableHitRate })
	p.WaitForEvent("CanaryBelowStableHitRate")
	p.WaitForPhase(4*time.Minute, "RolledBack")
	status := testkube.Get(p.Namespace, testkube.CanaryName, &v1alpha1.InferenceCanary{}).Status
	if status.RollbackCause != "WarmUpTimeout" || status.Rejected != nil {
		t.Fatalf("cause = %s, rejected = %v; want WarmUpTimeout without a rejection", status.RollbackCause, status.Rejected)
	}
	p.AssertReplicas(map[string]int32{"sim-v1": 2, "sim-v2": 0})

	p.StartRollout("sim-v1")
	p.WaitForPhase(time.Minute, "Stable")
	p.UpdateSpec(func(s *v1alpha1.InferenceCanarySpec) {
		s.Steps[0].CanaryReplicas = new(int32(2))
		s.Canary.DeploymentRef.Name = "sim-v2"
	})
	p.WaitForStatus(12*time.Minute, promoted)
	p.AssertReplicas(map[string]int32{"sim-v1": 0, "sim-v2": 2})
	if failures := p.load.failures(); len(failures) > 0 {
		t.Errorf("client requests failed: %v", failures)
	}
}

func testRollback(t *testing.T, namespace, degradation string) {
	t.Parallel()
	p := newPool(t, namespace, chats)
	p.StartRollout("sim-v2")
	p.WaitForStatus(10*time.Minute, func(s v1alpha1.InferenceCanaryStatus) bool { return s.CurrentStep >= degradeAtStep })
	p.reconfigureSimulators("v2", degradation)
	p.WaitForPhase(5*time.Minute, "RolledBack")

	p.AssertReplicas(map[string]int32{"sim-v1": 2, "sim-v2": 0})
	p.assertStrayUnused("v1")
	p.WaitForEvent("AnalysisFailed")
}
