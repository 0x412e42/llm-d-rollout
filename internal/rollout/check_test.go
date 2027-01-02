package rollout

import (
	"slices"
	"testing"
)

func TestCheckValidation(t *testing.T) {
	valid := Criterion{Name: "itlP95", Signal: tokenP95, MaxIncreasePercent: new(20)}
	tests := map[string]struct {
		change func(*Criterion)
		want   string
	}{
		"valid":            {func(*Criterion) {}, ""},
		"no_signal":        {func(c *Criterion) { c.Signal = Signal{} }, "signal is required"},
		"unknown_signal":   {func(c *Criterion) { c.Signal.Name = "e2e" }, "criterion itlP95: the metrics profile engine has no signal e2e"},
		"missing_quantile": {func(c *Criterion) { c.Signal.Quantile = 0 }, "quantile is required"},
		"useless_quantile": {func(c *Criterion) { c.Signal.Name = "errorRate" }, "quantile has no effect"},
		"no_limit":         {func(c *Criterion) { c.MaxIncreasePercent = nil }, "exactly one of"},
		"both_limits":      {func(c *Criterion) { c.MaxIncreasePoints = new(5) }, "exactly one of"},
		"limit_of_zero":    {func(c *Criterion) { *c.MaxIncreasePercent = 0 }, ""},
	}
	for name, test := range tests {
		t.Run(name, func(t *testing.T) {
			criterion := valid
			criterion.MaxIncreasePercent = new(*valid.MaxIncreasePercent)
			test.change(&criterion)
			assertProblem(t, Check{criterion}.Validate(testSpec().Profile), test.want)
		})
	}
	t.Run("unknown_check", func(t *testing.T) {
		spec := testSpec()
		spec.Checks["Latncy"] = nil
		assertProblem(t, spec.Validate(), "check Latncy: neither the presets")
	})
}

func TestOnlySignalsOfUsedChecksAreRead(t *testing.T) {
	spec := testSpec()
	if got, want := spec.signals(), []Signal{errorRate, tokenP95, firstTokenP50, firstTokenP99}; !slices.Equal(got, want) {
		t.Errorf("signals = %v, want %v", got, want)
	}
	spec.Steps = spec.Steps[:2]
	if got, want := spec.signals(), []Signal{errorRate, tokenP95}; !slices.Equal(got, want) {
		t.Errorf("signals = %v without Latency, want %v", got, want)
	}
}
