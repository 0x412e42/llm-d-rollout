package rollout

import (
	"slices"
	"testing"
	"time"

	"llm-d-rollout/internal/rollout/judge"
)

func TestCheckWithoutCriteriaIsRejected(t *testing.T) {
	spec := testSpec()
	spec.Checks["Latncy"] = nil
	assertProblem(t, spec.Validate(), "analysis.checks.Latncy has no criteria")
}

func TestEveryProblemIsReported(t *testing.T) {
	spec := testSpec()
	spec.Profile = MetricsProfile{Problem: "metrics.profile typo is unknown"}
	spec.Checks["Health"][0].Signal.Name = ""
	spec.Checks["Health"][1].MaxIncreasePercent = nil
	spec.Checks["Latency"] = judge.Check{{Name: "ttftP50", Signal: firstTokenP50, MaxIncreasePercent: new(20), CacheSensitive: true}}
	spec.DisruptionTimeout = time.Minute
	spec.Replacement.WarmUpTimeout = time.Minute
	spec.Replacement.HealthCheck.Timeout = time.Minute
	spec.Steps = []Step{Analyze{Check: "Latency", Interval: time.Minute, Count: 3, Timeout: time.Minute}, nil}
	want := `metrics.profile typo is unknown
analysis.checks.Health.errorRate.signal is required
analysis.checks.Health.itlP95.maxIncreasePercent or maxIncreasePoints is required, and not both
stableDisruption.timeout must exceed 3m0s, the time needed to observe a plateau
replacement.warmUpTimeout must exceed 3m0s, the time needed to observe a plateau
replacement.healthCheck.timeout must exceed 1m30s, the time its samples take
steps[0].analyze needs an earlier setWeight above 0
steps[0].analyze.warmUp.timeout must exceed 3m0s, the time needed to observe a plateau
steps[0].analyze.warmUp.minHitRatePercent is required, because check Latency has no preset with a default
steps[0].analyze.timeout must exceed 3m0s, the time its samples take
steps[1] needs one of setWeight, pause, analyze`
	if err := spec.Validate(); err == nil || err.Error() != want {
		t.Errorf("Validate() = %v\nwant %s", err, want)
	}
}

func TestOnlySignalsOfUsedChecksAreRead(t *testing.T) {
	spec := testSpec()
	if got, want := spec.signals(), []judge.Signal{errorRate, tokenP95, firstTokenP50, firstTokenP99}; !slices.Equal(got, want) {
		t.Errorf("signals = %v, want %v", got, want)
	}
	spec.Steps = spec.Steps[:2]
	if got, want := spec.signals(), []judge.Signal{errorRate, tokenP95}; !slices.Equal(got, want) {
		t.Errorf("signals = %v without Latency, want %v", got, want)
	}
}
