package judge

import (
	"strings"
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
		"unknown_signal":   {func(c *Criterion) { c.Signal.Name = "e2e" }, "itlP95.signal e2e is not in the metrics profile engine"},
		"missing_quantile": {func(c *Criterion) { c.Signal.Quantile = 0 }, "quantile is required"},
		"useless_quantile": {func(c *Criterion) { c.Signal.Name = "errorRate" }, "quantile has no effect"},
		"no_limit":         {func(c *Criterion) { c.MaxIncreasePercent = nil }, "itlP95.maxIncreasePercent or maxIncreasePoints is required, and not both"},
		"both_limits":      {func(c *Criterion) { c.MaxIncreasePoints = new(5) }, "itlP95.maxIncreasePercent or maxIncreasePoints is required, and not both"},
		"limit_of_zero":    {func(c *Criterion) { *c.MaxIncreasePercent = 0 }, ""},
	}
	for name, test := range tests {
		t.Run(name, func(t *testing.T) {
			criterion := valid
			criterion.MaxIncreasePercent = new(*valid.MaxIncreasePercent)
			test.change(&criterion)
			err := Check{criterion}.Validate("engine", map[string]bool{"errorRate": false, "itl": true})
			if test.want == "" && err != nil || test.want != "" && (err == nil || !strings.Contains(err.Error(), test.want)) {
				t.Errorf("error = %v, want %q", err, test.want)
			}
		})
	}
}
