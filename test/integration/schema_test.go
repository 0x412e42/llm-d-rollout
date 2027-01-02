package integration

import (
	"reflect"
	"strings"
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"llm-d-rollout/api/v1alpha1"
	"llm-d-rollout/test/internal/testkube"
)

func TestSchemaFillsDefaults(t *testing.T) {
	t.Parallel()
	namespace := testkube.NewNamespace(t, admin, "defaults")
	canary := newCanary()
	canary.Spec.Replacement = v1alpha1.Replacement{}
	namespace.Create(canary)
	spec := testkube.Get(namespace, testkube.CanaryName, &v1alpha1.InferenceCanary{}).Spec
	want := v1alpha1.ClassLabel{Key: "track", Stable: "stable", Canary: "canary", Old: "old", Pending: "pending"}
	if spec.ClassLabel != want {
		t.Errorf("classLabel = %+v, want %+v", spec.ClassLabel, want)
	}
	if timeout := spec.StableDisruption.Timeout; timeout.Hours() != 1 {
		t.Errorf("stableDisruption.timeout = %s, want 1h", timeout.Duration)
	}
	if percent := spec.Steps[1].Analyze.WarmUp.MinHitRatePercent; percent != nil {
		t.Errorf("analyze.warmUp.minHitRatePercent = %d, want none, because it would hide the default of the preset", *percent)
	}
	if timeout := spec.Steps[1].Analyze.Timeout; timeout.Hours() != 1 {
		t.Errorf("analyze.timeout = %s, want 1h", timeout.Duration)
	}
	replacement := v1alpha1.Replacement{
		MaxSurge: new(int32(1)), WarmUpTimeout: metav1.Duration{Duration: 10 * time.Minute},
		HealthCheck: v1alpha1.Sampling{
			Interval: metav1.Duration{Duration: 15 * time.Second}, Count: 3, FailureLimit: new(int32(1)), Timeout: metav1.Duration{Duration: time.Hour},
		},
	}
	if !reflect.DeepEqual(spec.Replacement, replacement) {
		t.Errorf("replacement = %+v, want %+v", spec.Replacement, replacement)
	}
	if spec.Analysis.MinRequests != 20 || spec.ProgressTimeout.Minutes() != 30 {
		t.Errorf("minRequests = %d, progressTimeout = %s; want 20 and 30m", spec.Analysis.MinRequests, spec.ProgressTimeout.Duration)
	}
}

func TestSchemaKeepsExplicitZeros(t *testing.T) {
	t.Parallel()
	namespace := testkube.NewNamespace(t, admin, "zeros")
	canary := newCanary()
	analysis := v1alpha1.Analysis{
		MaxOverflowPercent: new(int32(0)), MaxHitRateGapPoints: new(int32(0)), WarmUpTolerancePercent: new(int32(0)),
		Checks: map[string]v1alpha1.Check{"Latency": {
			"ttftP99":   {MaxIncreasePercent: new(int32(0)), CacheSensitive: new(false), MinRequests: new(int32(0))},
			"errorRate": {MaxIncreasePoints: new(int32(0))},
		}},
	}
	canary.Spec.Analysis = analysis
	canary.Spec.Steps[1].Analyze.WarmUp.MinHitRatePercent = new(int32(0))
	canary.Spec.Steps[1].Analyze.FailureLimit = new(int32(0))
	canary.Spec.Replacement.MaxSurge = new(int32(0))
	canary.Spec.StableDisruption.MinHitRatePercent = new(int32(0))
	namespace.Create(canary)

	spec := testkube.Get(namespace, testkube.CanaryName, &v1alpha1.InferenceCanary{}).Spec
	analysis.Window, analysis.MinRequests = spec.Analysis.Window, spec.Analysis.MinRequests
	if !reflect.DeepEqual(spec.Analysis, analysis) {
		t.Errorf("analysis limits = %+v, want zeros", spec.Analysis)
	}
	if percent := spec.Steps[1].Analyze.WarmUp.MinHitRatePercent; percent == nil || *percent != 0 {
		t.Errorf("warmUp.minHitRatePercent = %v, want 0", percent)
	}
	if limit := spec.Steps[1].Analyze.FailureLimit; limit == nil || *limit != 0 {
		t.Errorf("failureLimit = %v, want 0", limit)
	}
	if surge := spec.Replacement.MaxSurge; surge == nil || *surge != 0 {
		t.Errorf("maxSurge = %v, want 0", surge)
	}
	if percent := spec.StableDisruption.MinHitRatePercent; percent == nil || *percent != 0 {
		t.Errorf("stableDisruption.minHitRatePercent = %v, want 0", percent)
	}
}

func TestSchemaRejectsInvalidSpecs(t *testing.T) {
	t.Parallel()
	namespace := testkube.NewNamespace(t, admin, "invalid")
	percent := int32(101)
	tests := map[string]struct {
		change func(*v1alpha1.InferenceCanarySpec)
		want   string
	}{
		"two_actions_in_a_step": {func(s *v1alpha1.InferenceCanarySpec) { s.Steps[0].Pause = &metav1.Duration{Duration: time.Minute} }, "exactly one of"},
		"surge_above_1":         {func(s *v1alpha1.InferenceCanarySpec) { s.Replacement.MaxSurge = new(int32(2)) }, "less than or equal to 1"},
		"weight_above_100":      {func(s *v1alpha1.InferenceCanarySpec) { s.Steps[0].SetWeight = &percent }, "less than or equal to 100"},
		"quantile_of_1": {func(s *v1alpha1.InferenceCanarySpec) {
			s.Analysis.Checks = map[string]v1alpha1.Check{"Health": {"itlP95": {Quantile: new(1.0)}}}
		}, "should be less than 1"},
		"equal_classes": {func(s *v1alpha1.InferenceCanarySpec) { s.ClassLabel.Old = "stable" }, "must be distinct"},
		"no_steps":      {func(s *v1alpha1.InferenceCanarySpec) { s.Steps = nil }, "spec.steps"},
	}
	for name, test := range tests {
		t.Run(name, func(t *testing.T) {
			canary := newCanary()
			canary.Namespace = namespace.Name
			test.change(&canary.Spec)
			if err := admin.Create(t.Context(), canary); err == nil || !strings.Contains(err.Error(), test.want) {
				t.Errorf("error = %v, want one with %q", err, test.want)
			}
		})
	}
}
