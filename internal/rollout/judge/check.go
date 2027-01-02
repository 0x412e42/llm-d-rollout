package judge

import (
	"errors"
	"fmt"
	"math"
	"slices"

	"llm-d-rollout/internal/rollout/field"
)

// Check lists what a sample must meet.
type Check []Criterion

// Criterion bounds how much worse one signal may be on the canary than on stable.
type Criterion struct {
	Name   string
	Signal Signal
	// MaxIncreasePercent is relative to stable. Exactly one of the limits is set.
	MaxIncreasePercent *int
	// MaxIncreasePoints is in percentage points, for signals that are a rate from 0 to 1.
	MaxIncreasePoints *int
	// CacheSensitive signals are worse on a cold cache. They are compared on a warm
	// canary, and a low hit rate excuses them.
	CacheSensitive bool
	// MinRequests is needed per version, or the criterion is skipped.
	MinRequests int
}

// Validate takes the signals of the profile, each with whether its query needs a
// quantile. They are nil if the profile has a problem of its own, and then only the
// rest is checked.
func (c Check) Validate(profile string, signals map[string]bool) error {
	var problems []error
	for _, criterion := range c {
		problems = append(problems, field.Prefix(criterion.Name+".", criterion.validate(profile, signals)))
	}
	return errors.Join(problems...)
}

func (c Criterion) validate(profile string, signals map[string]bool) error {
	var limits error
	if (c.MaxIncreasePercent == nil) == (c.MaxIncreasePoints == nil) {
		limits = errors.New("maxIncreasePercent or maxIncreasePoints is required, and not both")
	}
	return errors.Join(c.validateSignal(profile, signals), limits)
}

func (c Criterion) validateSignal(profile string, signals map[string]bool) error {
	needsQuantile, defined := signals[c.Signal.Name]
	switch {
	case c.Signal.Name == "":
		return errors.New("signal is required")
	case signals == nil:
		return nil
	case !defined:
		return fmt.Errorf("signal %s is not in the metrics profile %s", c.Signal.Name, profile)
	case needsQuantile && c.Signal.Quantile == 0:
		return fmt.Errorf("quantile is required, because signal %s of the metrics profile %s uses {{.Quantile}}", c.Signal.Name, profile)
	case !needsQuantile && c.Signal.Quantile != 0:
		return fmt.Errorf("quantile has no effect, because signal %s of the metrics profile %s does not use {{.Quantile}}", c.Signal.Name, profile)
	default:
		return nil
	}
}

func (c Check) CacheSensitive() bool {
	return slices.ContainsFunc(c, func(criterion Criterion) bool { return criterion.CacheSensitive })
}

func (c Check) Signals() []Signal {
	var signals []Signal
	for _, criterion := range c {
		if !slices.Contains(signals, criterion.Signal) {
			signals = append(signals, criterion.Signal)
		}
	}
	return signals
}

func (c Criterion) judge(limits Limits, hasHitRate bool, stable, canary Stats) (Verdict, string) {
	if min(stable.Requests, canary.Requests) < float64(c.MinRequests) {
		return Pass, ""
	}
	before, after := stable.Signals[c.Signal], canary.Signals[c.Signal]
	if before == nil || after == nil {
		return Inconclusive, fmt.Sprintf("no data for %s", c.Signal)
	}
	worse, detail := c.exceeded(*before, *after, stable.Requests, canary.Requests)
	switch {
	case !worse:
		return Pass, ""
	case !c.CacheSensitive || !hasHitRate:
		return Fail, detail
	case stable.HitRate == nil || canary.HitRate == nil:
		return Inconclusive, detail + ", and no hit rate tells whether cache misses explain it"
	case *canary.HitRate < limits.ComparableHitRate(*stable.HitRate):
		return LowHitRate, detail
	default:
		return Fail, detail
	}
}

func (c Criterion) exceeded(stable, canary, stableRequests, canaryRequests float64) (bool, string) {
	if c.MaxIncreasePoints != nil {
		return 100*(canary-stable) > float64(*c.MaxIncreasePoints)+rateNoise(stableRequests, canaryRequests),
			fmt.Sprintf("%s %.1f%% vs %.1f%% on stable", c.Name, 100*canary, 100*stable)
	}
	return canary > stable*(1+float64(*c.MaxIncreasePercent)/100),
		fmt.Sprintf("%s %.4g vs %.4g on stable", c.Name, canary, stable)
}

func rateNoise(stableRequests, canaryRequests float64) float64 {
	return 100 * 2 * math.Sqrt(1/stableRequests+1/canaryRequests)
}
