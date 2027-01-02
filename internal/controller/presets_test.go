package controller

import (
	"maps"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"llm-d-rollout/api/v1alpha1"
	"llm-d-rollout/internal/adapter/prom"
	"llm-d-rollout/internal/rollout"
	"llm-d-rollout/internal/rollout/judge"
)

const testPresets = `
Health:
  criteria:
    errorRate: {signal: errorRate, maxIncreasePoints: 5}
    itlP95: {signal: itl, quantile: 0.95, maxIncreasePercent: 20}
Latency:
  include: Health
  warmUp: {timeout: 15m, minHitRatePercent: 80}
  criteria:
    ttftP99: {signal: ttft, quantile: 0.99, maxIncreasePercent: 100, cacheSensitive: true, minRequests: 200}
`

func parseTestProfiles(t *testing.T) prom.Profiles {
	t.Helper()
	profiles, err := prom.ParseProfiles([]byte(`
engine: {requests: requests, errorRate: errors, itl: "itl{{.Quantile}}", ttft: "ttft{{.Quantile}}", e2e: "e2e{{.Quantile}}"}
bare: {requests: requests, itl: "itl{{.Quantile}}", errorRate: errors}
`))
	if err != nil {
		t.Fatal(err)
	}
	return profiles
}

func parseTestPresets(t *testing.T) Presets {
	t.Helper()
	presets, err := ParsePresets([]byte(testPresets), parseTestProfiles(t))
	if err != nil {
		t.Fatal(err)
	}
	return presets
}

func TestChecksMergePresetsAndOverrides(t *testing.T) {
	errorRate := judge.Criterion{Name: "errorRate", Signal: judge.Signal{Name: "errorRate"}, MaxIncreasePoints: new(5)}
	tokens := judge.Criterion{Name: "itlP95", Signal: judge.Signal{Name: "itl", Quantile: 0.95}, MaxIncreasePercent: new(20)}
	firstToken := judge.Criterion{
		Name: "ttftP99", Signal: judge.Signal{Name: "ttft", Quantile: 0.99}, MaxIncreasePercent: new(100), CacheSensitive: true, MinRequests: 200,
	}
	request := judge.Criterion{Name: "e2eP50", Signal: judge.Signal{Name: "e2e", Quantile: 0.5}, MaxIncreasePercent: new(10)}
	requestOverride := v1alpha1.Criterion{Signal: "e2e", Quantile: new(0.5), MaxIncreasePercent: new(int32(10))}
	strictTokens, lenientTokens := tokens, tokens
	strictTokens.MaxIncreasePercent, lenientTokens.MaxIncreasePercent = new(0), new(50)
	changedFirstToken := judge.Criterion{
		Name: "ttftP99", Signal: judge.Signal{Name: "ttft", Quantile: 0.9}, MaxIncreasePercent: new(100),
	}
	tests := map[string]struct {
		overrides map[string]v1alpha1.Check
		want      rollout.Checks
	}{
		"presets": {nil, rollout.Checks{
			"Health": {errorRate, tokens}, "Latency": {errorRate, tokens, firstToken},
		}},
		"preset_and_those_that_include_it": {
			map[string]v1alpha1.Check{"Health": {"itlP95": {MaxIncreasePercent: new(int32(0))}}},
			rollout.Checks{"Health": {errorRate, strictTokens}, "Latency": {errorRate, strictTokens, firstToken}},
		},
		"included_criterion_of_one_preset": {
			map[string]v1alpha1.Check{"Latency": {"itlP95": {MaxIncreasePercent: new(int32(50))}}},
			rollout.Checks{"Health": {errorRate, tokens}, "Latency": {errorRate, lenientTokens, firstToken}},
		},
		"every_other_field": {
			map[string]v1alpha1.Check{"Latency": {"ttftP99": {Quantile: new(0.9), CacheSensitive: new(false), MinRequests: new(int32(0))}}},
			rollout.Checks{"Health": {errorRate, tokens}, "Latency": {errorRate, tokens, changedFirstToken}},
		},
		"added_criterion": {
			map[string]v1alpha1.Check{"Latency": {"e2eP50": requestOverride}},
			rollout.Checks{"Health": {errorRate, tokens}, "Latency": {request, errorRate, tokens, firstToken}},
		},
		"own_check": {
			map[string]v1alpha1.Check{"EndToEnd": {"e2eP50": requestOverride}},
			rollout.Checks{"Health": {errorRate, tokens}, "Latency": {errorRate, tokens, firstToken}, "EndToEnd": {request}},
		},
	}
	for name, test := range tests {
		t.Run(name, func(t *testing.T) {
			presets := parseTestPresets(t)
			spec := v1alpha1.InferenceCanarySpec{
				Metrics:  v1alpha1.Metrics{Profile: "engine"},
				Steps:    []v1alpha1.Step{{Analyze: &v1alpha1.Analyze{Check: "Latency"}}},
				Analysis: v1alpha1.Analysis{Checks: test.overrides},
			}
			got := toSpec(spec, rollout.MetricsProfile{}, presets).Checks
			if !reflect.DeepEqual(got, test.want) {
				t.Errorf("checks = %+v, want %+v", got, test.want)
			}
			if !reflect.DeepEqual(presets, parseTestPresets(t)) {
				t.Error("the overrides of one resource changed the presets for all")
			}
		})
	}
}

func TestWarmUpDefaultsComeFromThePreset(t *testing.T) {
	tests := map[string]struct {
		check  string
		warmUp v1alpha1.WarmUp
		want   rollout.WarmUp
	}{
		"preset":    {"Latency", v1alpha1.WarmUp{}, rollout.WarmUp{Timeout: 15 * time.Minute, MinHitRatePercent: new(80)}},
		"timeout":   {"Latency", v1alpha1.WarmUp{Timeout: metav1.Duration{Duration: time.Hour}}, rollout.WarmUp{Timeout: time.Hour, MinHitRatePercent: new(80)}},
		"zero":      {"Latency", v1alpha1.WarmUp{MinHitRatePercent: new(int32(0))}, rollout.WarmUp{Timeout: 15 * time.Minute, MinHitRatePercent: new(0)}},
		"no_preset": {"EndToEnd", v1alpha1.WarmUp{}, rollout.WarmUp{}},
	}
	for name, test := range tests {
		t.Run(name, func(t *testing.T) {
			step := toStep(v1alpha1.Step{Analyze: &v1alpha1.Analyze{Check: test.check, WarmUp: test.warmUp}}, parseTestPresets(t))
			if got := step.(rollout.Analyze).WarmUp; !reflect.DeepEqual(got, test.want) {
				t.Errorf("warmUp = %+v, want %+v", got, test.want)
			}
		})
	}
}

func TestReplacementTimeoutBoundsTheHoldsOfItsHealthCheck(t *testing.T) {
	timeout := metav1.Duration{Duration: 7 * time.Minute}
	spec := toSpec(v1alpha1.InferenceCanarySpec{Replacement: v1alpha1.Replacement{WarmUpTimeout: timeout}}, rollout.MetricsProfile{}, parseTestPresets(t))
	if got := spec.Replacement.HealthCheck.WarmUp.Timeout; got != timeout.Duration {
		t.Errorf("warmUp.timeout = %s, want %s", got, timeout.Duration)
	}
}

func TestIncludedWarmUpApplies(t *testing.T) {
	presets, err := ParsePresets([]byte(testPresets+"Strict: {include: Latency, warmUp: {minHitRatePercent: 95}}"), parseTestProfiles(t))
	if err != nil {
		t.Fatal(err)
	}
	strict := presets.resolve("Strict", nil)
	if strict.WarmUp.Timeout.Duration != 15*time.Minute || *strict.WarmUp.MinHitRatePercent != 95 {
		t.Errorf("warmUp = %+v, want 15m from Latency and 95", strict.WarmUp)
	}
	if names := slices.Sorted(maps.Keys(strict.Criteria)); !slices.Equal(names, []string{"errorRate", "itlP95", "ttftP99"}) {
		t.Errorf("criteria = %v, want those of Health and Latency", names)
	}
}

func TestInvalidPresets(t *testing.T) {
	tests := map[string]struct{ content, want string }{
		"no_health":       {"Latency: {}", "preset Health is required"},
		"unknown_field":   {strings.Replace(testPresets, "quantile: 0.95", "quantil: 0.95", 1), `unknown field "quantil"`},
		"unknown_include": {strings.Replace(testPresets, "include: Health", "include: Helth", 1), "analysis preset Latency: includes the unknown preset Helth"},
		"cycle":           {strings.Replace(testPresets, "Health:\n", "Health:\n  include: Latency\n", 1), "analysis preset Health: includes itself"},
		"unknown_signal":  {strings.Replace(testPresets, "signal: ttft", "signal: tfft", 1), "analysis preset Latency: ttftP99.signal tfft is not in the metrics profile"},
		"no_quantile":     {strings.Replace(testPresets, "quantile: 0.95, ", "", 1), "quantile is required"},
		"no_criteria":     {testPresets + "Empty: {}", "analysis preset Empty"},
	}
	for name, test := range tests {
		t.Run(name, func(t *testing.T) {
			if _, err := ParsePresets([]byte(test.content), parseTestProfiles(t)); err == nil || !strings.Contains(err.Error(), test.want) {
				t.Errorf("ParsePresets() = %v, want %q", err, test.want)
			}
		})
	}
}
