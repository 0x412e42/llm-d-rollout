package rollout

import (
	"slices"
	"testing"

	"llm-d-rollout/internal/rollout/judge"
)

func TestCheckWithoutCriteriaIsRejected(t *testing.T) {
	spec := testSpec()
	spec.Checks["Latncy"] = nil
	assertProblem(t, spec.Validate(), "check Latncy: neither the presets")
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
