package rollout

import (
	"errors"
	"fmt"
	"math"
	"slices"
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

// Signal names a query of the metrics profile.
type Signal struct {
	Name string
	// Quantile is 0 if the query takes none.
	Quantile float64
}

func (s Signal) String() string {
	if s.Quantile == 0 {
		return s.Name
	}
	return fmt.Sprintf("%s p%.4g", s.Name, 100*s.Quantile)
}

func (c Check) Validate(profile MetricsProfile) error {
	if len(c) == 0 {
		return errors.New("neither the presets of the controller nor analysis.checks have criteria for it")
	}
	for _, criterion := range c {
		if err := criterion.validate(profile); err != nil {
			return fmt.Errorf("criterion %s: %w", criterion.Name, err)
		}
	}
	return nil
}

func (c Criterion) validate(profile MetricsProfile) error {
	needsQuantile, defined := profile.Signals[c.Signal.Name]
	switch {
	case c.Signal.Name == "":
		return errors.New("signal is required")
	case (c.MaxIncreasePercent == nil) == (c.MaxIncreasePoints == nil):
		return errors.New("exactly one of maxIncreasePercent and maxIncreasePoints is required")
	case !defined:
		return fmt.Errorf("the metrics profile %s has no signal %s", profile.Name, c.Signal.Name)
	case needsQuantile && c.Signal.Quantile == 0:
		return fmt.Errorf("quantile is required, because signal %s of the metrics profile %s uses {{.Quantile}}", c.Signal.Name, profile.Name)
	case !needsQuantile && c.Signal.Quantile != 0:
		return fmt.Errorf("quantile has no effect, because signal %s of the metrics profile %s does not use {{.Quantile}}", c.Signal.Name, profile.Name)
	default:
		return nil
	}
}

func (c Check) cacheSensitive() bool {
	return slices.ContainsFunc(c, func(criterion Criterion) bool { return criterion.CacheSensitive })
}

func (c Check) signals() []Signal {
	var signals []Signal
	for _, criterion := range c {
		if !slices.Contains(signals, criterion.Signal) {
			signals = append(signals, criterion.Signal)
		}
	}
	return signals
}

func (c Criterion) judge(spec Spec, stable, canary Stats) (verdict, string) {
	if min(stable.Requests, canary.Requests) < float64(c.MinRequests) {
		return verdictPass, ""
	}
	before, after := stable.Signals[c.Signal], canary.Signals[c.Signal]
	if before == nil || after == nil {
		return verdictInconclusive, fmt.Sprintf("no data for %s", c.Signal)
	}
	worse, detail := c.exceeded(*before, *after, stable.Requests, canary.Requests)
	switch {
	case !worse:
		return verdictPass, ""
	case !c.CacheSensitive || !spec.Profile.HitRate:
		return verdictFail, detail
	case stable.HitRate == nil || canary.HitRate == nil:
		return verdictInconclusive, detail + ", and no hit rate tells whether cache misses explain it"
	case *canary.HitRate < spec.Limits.comparableHitRate(*stable.HitRate):
		return verdictLowHitRate, detail
	default:
		return verdictFail, detail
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
