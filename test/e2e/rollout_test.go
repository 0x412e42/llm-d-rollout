//go:build e2e

package e2e

import (
	"testing"
	"time"

	"llm-d-rollout/api/v1alpha1"
	"llm-d-rollout/test/internal/testkube"
)

// degradeAtStep is the wait before the last analysis in testdata/canary.yaml.
const degradeAtStep = 5

func TestRollouts(t *testing.T) {
	cluster := testkube.Namespace{T: t, Kube: kube}
	cluster.CreateFromFile("../../config/crd/rollout.llm-d.ai_inferencecanaries.yaml")
	cluster.CreateFromFile("testdata/prometheus.yaml")

	t.Run("healthy_cold_canary_is_promoted", testPromotion)
	t.Run("slow_canary_is_rolled_back", func(t *testing.T) {
		testRollback(t, "slow", `{"latencies":{"inter-token-latency":"15ms"}}`)
	})
	t.Run("failing_canary_is_rolled_back", func(t *testing.T) {
		testRollback(t, "errors", `{"failure-injection-rate":40,"failure-types":["server_error"]}`)
	})
}

func testPromotion(t *testing.T) {
	t.Parallel()
	p := newPool(t, "healthy")
	p.StartRollout("sim-v2")
	p.WaitForPhase(10*time.Minute, "ScalingUp", "Switching", "Draining")
	p.killController()
	p.WaitForStatus(4*time.Minute, func(s v1alpha1.InferenceCanaryStatus) bool {
		return s.Phase == "Stable" && s.Stable.Version == "v2"
	})

	p.AssertReplicas(map[string]int32{"sim-v1": 0, "sim-v2": 2})
	p.assertStrayUnused("v2")
	if p.load.served("v2") == 0 {
		t.Error("the promoted version served nothing")
	}
	if failures := p.load.failures(); len(failures) > 0 {
		t.Errorf("client requests failed: %v", failures)
	}
}

func testRollback(t *testing.T, namespace, degradation string) {
	t.Parallel()
	p := newPool(t, namespace)
	p.StartRollout("sim-v2")
	p.WaitForStatus(10*time.Minute, func(s v1alpha1.InferenceCanaryStatus) bool { return s.CurrentStep >= degradeAtStep })
	p.reconfigureSimulators("v2", degradation)
	p.WaitForPhase(5*time.Minute, "RolledBack")

	p.AssertReplicas(map[string]int32{"sim-v1": 2, "sim-v2": 0})
	p.assertStrayUnused("v1")
	p.WaitForEvent("AnalysisFailed")
}
