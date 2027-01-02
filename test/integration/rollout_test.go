package integration

import (
	"slices"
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

func newCanary() *v1alpha1.InferenceCanary {
	seconds := func(count int) metav1.Duration { return metav1.Duration{Duration: time.Duration(count) * time.Second} }
	return &v1alpha1.InferenceCanary{
		ObjectMeta: metav1.ObjectMeta{Name: testkube.CanaryName},
		Spec: v1alpha1.InferenceCanarySpec{
			EPP:            v1alpha1.EPPReference{ConfigMap: v1alpha1.ConfigMapKey{Name: "router-epp"}},
			VersionLabel:   "revision",
			Canary:         v1alpha1.CanaryReference{DeploymentRef: v1alpha1.DeploymentReference{Name: "v1"}},
			StableReplicas: 2,
			Steps: []v1alpha1.Step{
				{SetWeight: new(int32(20))},
				{Analyze: &v1alpha1.Analyze{Check: "Latency", WarmUp: v1alpha1.WarmUp{Timeout: seconds(60)}, Sampling: v1alpha1.Sampling{Interval: seconds(1), Count: 3}}},
			},
			Analysis:    v1alpha1.Analysis{Window: seconds(1)},
			Replacement: v1alpha1.Replacement{HealthCheck: v1alpha1.Sampling{Interval: seconds(1), Count: 3}},
		},
	}
}

func startRollout(p *pool, canary *v1alpha1.InferenceCanary) {
	p.T.Helper()
	p.Create(canary)
	p.WaitForPhase(20*time.Second, "Stable")
	p.StartRollout("v2")
}

func waitForPromotion(p *pool) {
	p.T.Helper()
	p.WaitForStatus(time.Minute, func(s v1alpha1.InferenceCanaryStatus) bool {
		return s.Phase == "Stable" && s.Stable.Version == "2"
	})
}

func TestPromotionSurvivesAKilledController(t *testing.T) {
	t.Parallel()
	p := newPool(t, "promotion")
	c := startController(t, p)
	startRollout(p, newCanary())

	p.WaitForStatus(time.Minute, func(s v1alpha1.InferenceCanaryStatus) bool { return s.Replacement == "WarmingUp" })
	c.kill()
	p.AssertReplicas(map[string]int32{"v1": 1, "v2": 1})
	c.start()

	waitForPromotion(p)
	p.AssertReplicas(map[string]int32{"v1": 0, "v2": 2})
	p.WaitForEvent("Promoted")
	p.WaitForEvent("RouterNotFound")
}

func TestSlowCanaryIsRolledBack(t *testing.T) {
	t.Parallel()
	p := newPool(t, "rollback")
	p.setCanaryITL(0.05)
	startController(t, p)
	startRollout(p, newCanary())

	p.WaitForPhase(time.Minute, "RolledBack")
	p.AssertReplicas(map[string]int32{"v1": 2, "v2": 0})
	p.WaitForEvent("AnalysisFailed")
}

func TestRolloutWaitsForEverySignal(t *testing.T) {
	t.Parallel()
	p := newPool(t, "signals")
	p.noFirstTokens.Store(true)
	startController(t, p)
	startRollout(p, newCanary())

	p.WaitForStatus(20*time.Second, func(s v1alpha1.InferenceCanaryStatus) bool {
		ready := meta.FindStatusCondition(s.Conditions, "MetricsReady")
		return ready != nil && ready.Status == metav1.ConditionFalse && strings.Contains(ready.Message, "ttft p50")
	})
	if phase := p.Status().Phase; phase != "Stable" {
		t.Errorf("phase = %s, want Stable", phase)
	}
	p.AssertReplicas(map[string]int32{"v1": 2, "v2": 0})

	p.noFirstTokens.Store(false)
	p.WaitForStatus(time.Minute, func(s v1alpha1.InferenceCanaryStatus) bool {
		return s.Phase == "Progressing" && meta.IsStatusConditionTrue(s.Conditions, "MetricsReady") && s.HitRateGates == "On"
	})
}

func TestCriteriaOfTheResourceAreApplied(t *testing.T) {
	t.Parallel()
	p := newPool(t, "criteria")
	p.setCanaryITL(0.05)
	startController(t, p)
	canary := newCanary()
	canary.Spec.Analysis.Checks = map[string]v1alpha1.Check{"Health": {"itlP95": {Signal: "typo"}}}
	p.Create(canary)
	p.WaitForStatus(20*time.Second, func(s v1alpha1.InferenceCanaryStatus) bool {
		return meta.IsStatusConditionTrue(s.Conditions, "Degraded") && strings.Contains(s.Message, "analysis.checks.Health.itlP95.signal typo is not in the metrics profile")
	})
	p.UpdateSpec(func(s *v1alpha1.InferenceCanarySpec) {
		s.Analysis.Checks = map[string]v1alpha1.Check{"Health": {"itlP95": {Quantile: new(0.9), MaxIncreasePercent: new(int32(500))}}}
	})
	p.WaitForPhase(20*time.Second, "Stable")
	p.StartRollout("v2")
	waitForPromotion(p)
}

func TestDegradedListsEveryProblem(t *testing.T) {
	t.Parallel()
	p := newPool(t, "problems")
	startController(t, p)
	canary := newCanary()
	canary.Spec.Metrics.Signals = map[string]string{"itl": "{{.Pod}}", "ttft": "{{"}
	canary.Spec.Analysis.Checks = map[string]v1alpha1.Check{
		"Latncy": {},
		"Health": {"errorRate": {MaxIncreasePercent: new(int32(5))}},
	}
	canary.Spec.Replacement.WarmUpTimeout = metav1.Duration{Duration: time.Second}
	canary.Spec.Steps = canary.Spec.Steps[1:]
	p.Create(canary)
	p.WaitForStatus(20*time.Second, func(s v1alpha1.InferenceCanaryStatus) bool {
		return meta.IsStatusConditionTrue(s.Conditions, "Degraded")
	})
	problems := strings.Split(meta.FindStatusCondition(p.Status().Conditions, "Degraded").Message, "\n")
	want := []string{
		"metrics.signals.itl is invalid",
		"metrics.signals.ttft is invalid",
		"analysis.checks.Health.errorRate.maxIncreasePercent or maxIncreasePoints is required, and not both",
		"analysis.checks.Latency.errorRate.maxIncreasePercent or maxIncreasePoints is required, and not both",
		"analysis.checks.Latncy has no criteria",
		"replacement.warmUpTimeout must exceed 3s",
		"steps[0].analyze needs an earlier setWeight above 0",
	}
	if !slices.EqualFunc(problems, want, strings.HasPrefix) {
		t.Errorf("Degraded lists:\n%s\nwant:\n%s", strings.Join(problems, "\n"), strings.Join(want, "\n"))
	}
}

func TestSignalsOfTheResourceAreMergedOverTheProfile(t *testing.T) {
	t.Parallel()
	p := newPool(t, "resource-signals")
	p.setCanaryITL(0.05)
	startController(t, p)
	canary := newCanary()
	canary.Spec.Metrics.Signals = map[string]string{"itl": "time_to_first_token{{.Pod}}"}
	p.Create(canary)
	p.WaitForStatus(20*time.Second, func(s v1alpha1.InferenceCanaryStatus) bool {
		return meta.IsStatusConditionTrue(s.Conditions, "Degraded") && strings.Contains(s.Message, "metrics.signals.itl is invalid")
	})
	p.UpdateSpec(func(s *v1alpha1.InferenceCanarySpec) {
		s.Metrics.Signals = map[string]string{"itl": "time_to_first_token{{.Quantile}}", "queue": "inter_token_latency{{.Pods}}"}
	})
	p.WaitForPhase(20*time.Second, "Stable")
	p.StartRollout("v2")
	waitForPromotion(p)

	p.UpdateSpec(func(s *v1alpha1.InferenceCanarySpec) {
		s.Analysis.Checks = map[string]v1alpha1.Check{"Health": {"queue": {Signal: "queue", MaxIncreasePercent: new(int32(10))}}}
	})
	p.setCanaryITL(0.001)
	p.StartRollout("v1")
	p.WaitForPhase(time.Minute, "RolledBack")
}

func TestReplacedStablePodHoldsTheRollout(t *testing.T) {
	t.Parallel()
	p := newPool(t, "disruption")
	startController(t, p)
	canary := newCanary()
	canary.Spec.Steps[1].Analyze.Count = 5
	startRollout(p, canary)

	p.WaitForPhase(20*time.Second, "Progressing")
	if err := admin.DeleteAllOf(t.Context(), &corev1.Pod{}, client.InNamespace(p.Name),
		client.MatchingLabels{"revision": "1"}, client.GracePeriodSeconds(0)); err != nil {
		t.Fatal(err)
	}
	p.WaitForEvent("StableDisrupted")
	p.WaitForEvent("StableWarm")
	waitForPromotion(p)
}

func TestPodsOutsideTheRolloutStayPending(t *testing.T) {
	t.Parallel()
	p := newPool(t, "strays")
	p.Create(&corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Name: "stray", Labels: map[string]string{"app": "sim", "role": "worker", "revision": "stray"}},
		Spec:       corev1.PodSpec{Containers: []corev1.Container{{Name: "sim", Image: "sim"}}},
	})
	startController(t, p)
	p.Create(newCanary())

	p.WaitForStatus(20*time.Second, func(s v1alpha1.InferenceCanaryStatus) bool { return s.UnlabeledPods == 1 })
	if track := testkube.Get(p.Namespace, "stray", &corev1.Pod{}).Labels["track"]; track != "pending" {
		t.Errorf("track = %q, want pending", track)
	}
}
