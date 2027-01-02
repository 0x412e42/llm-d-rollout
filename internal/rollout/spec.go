package rollout

import (
	"encoding/json"
	"errors"
	"fmt"
	"hash/fnv"
	"maps"
	"slices"
	"time"
)

// WarmUpWindows is how many consecutive windows of cache hit rate must agree
// before the cache counts as warm.
const WarmUpWindows = 3

type Spec struct {
	CanaryDeployment string
	// StableReplicas is the size of the pool, and of a promoted version.
	StableReplicas int
	Steps          []Step
	Replacement    Replacement
	// KeepHistory limits the retired Deployments kept; nil never deletes one.
	KeepHistory     *int
	ProgressTimeout time.Duration
	// DisruptionTimeout bounds waiting for cold stable pods to warm up.
	DisruptionTimeout time.Duration
	Window            time.Duration
	Profile           MetricsProfile
	Checks            map[string]Check
	Limits            Limits
	Paused            bool
	Abort             bool
}

type MetricsProfile struct {
	Name  string
	Known bool
	// HitRate reports whether the profile has a hit rate. Without one, nothing
	// waits for a warm cache or is excused by a cold one.
	HitRate bool
	// Signals tells for each signal whether its query needs a quantile.
	Signals map[string]bool
}

// Replacement covers replacing stable pods by canary pods one at a time.
type Replacement struct {
	// MaxSurge is 0 or 1. With 0, the stable pod leaves first.
	MaxSurge      int
	WarmUpTimeout time.Duration
	HealthCheck   Analyze
}

type Limits struct {
	OverflowPercent        int
	HitRateGapPoints       int
	WarmUpTolerancePercent int
	MinHitRatePercent      int
	MinRequests            int
}

func (s Spec) Validate() error {
	if s.CanaryDeployment == "" {
		return errors.New("canary.deploymentRef.name is required")
	}
	if s.StableReplicas < 1 {
		return errors.New("stableReplicas must be at least 1")
	}
	if err := s.Profile.validate(); err != nil {
		return err
	}
	if s.Window <= 0 {
		return errors.New("analysis.window must be positive")
	}
	if s.DisruptionTimeout <= s.plateauTime() {
		return fmt.Errorf("stableDisruption.timeout must exceed %s, the time needed to observe a plateau", s.plateauTime())
	}
	if err := s.validateChecks(); err != nil {
		return err
	}
	if err := s.validateReplacement(); err != nil {
		return err
	}
	for i, step := range s.Steps {
		if step == nil {
			return fmt.Errorf("steps[%d]: one of setWeight, pause, analyze is required", i)
		}
		if err := step.validate(s, s.Steps[:i]); err != nil {
			return fmt.Errorf("steps[%d]: %w", i, err)
		}
	}
	return nil
}

func (s Spec) validateChecks() error {
	for _, name := range slices.Sorted(maps.Keys(s.Checks)) {
		if err := s.Checks[name].Validate(s.Profile); err != nil {
			return fmt.Errorf("check %s: %w", name, err)
		}
	}
	return nil
}

func (s Spec) validateReplacement() error {
	if s.maxPods() < 2 {
		return errors.New("replacement.maxSurge 0 needs stableReplicas of at least 2, or no pod is left to serve")
	}
	if s.Replacement.WarmUpTimeout <= s.plateauTime() {
		return fmt.Errorf("replacement.warmUpTimeout must exceed %s, the time needed to observe a plateau", s.plateauTime())
	}
	if err := s.Replacement.HealthCheck.validateSampling(s); err != nil {
		return fmt.Errorf("replacement.healthCheck.%w", err)
	}
	return nil
}

func (p MetricsProfile) validate() error {
	if !p.Known {
		return fmt.Errorf("the controller has no metrics profile %q", p.Name)
	}
	return nil
}

func (s Spec) plateauTime() time.Duration {
	return WarmUpWindows * s.Window
}

func (s Spec) signals() []Signal {
	criteria := slices.Clone(s.Checks[s.Replacement.HealthCheck.Check])
	for _, step := range s.Steps {
		if analyze, ok := step.(Analyze); ok {
			criteria = append(criteria, s.Checks[analyze.Check]...)
		}
	}
	return criteria.signals()
}

func (s Spec) stepsHash() string {
	var steps []hashedStep
	for _, step := range s.Steps {
		steps = append(steps, step.hashed())
	}
	hash := fnv.New64a()
	_ = json.NewEncoder(hash).Encode(steps)
	return fmt.Sprintf("%016x", hash.Sum64())
}
