package rollout

import (
	"errors"
	"fmt"
	"hash/fnv"
	"slices"
	"time"
)

// WarmUpWindows is how many consecutive windows of cache hit rate must agree
// before the cache counts as warm.
const WarmUpWindows = 3

type Check string

const (
	// CheckHealth compares signals that do not depend on the KV cache: ITL,
	// errors, overflow, and whether the canary gets requests at all.
	CheckHealth Check = "Health"
	// CheckLatency adds TTFT to CheckHealth and is valid only on a warm canary.
	// A slow TTFT fails it only if the canary's hit rate is close to stable.
	CheckLatency Check = "Latency"
)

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
	Limits            Limits
	Paused            bool
	Abort             bool
}

type MetricsProfile struct {
	Name  string
	Known bool
	// HitRate reports whether the profile has a hit rate. Without one, nothing
	// waits for a warm cache, and a slow TTFT always fails a sample.
	HitRate bool
}

type Step struct {
	SetWeight *int
	WarmUp    *WarmUp
	Analyze   *Analyze
}

// Replacement covers replacing stable pods by canary pods one at a time.
type Replacement struct {
	// MaxSurge is 0 or 1. With 0, the stable pod leaves first.
	MaxSurge      int
	WarmUpTimeout time.Duration
	HealthCheck   Analyze
}

type WarmUp struct {
	Interval          time.Duration
	Timeout           time.Duration
	MinHitRatePercent int
}

type Analyze struct {
	Check        Check
	Interval     time.Duration
	Count        int
	FailureLimit int
	Timeout      time.Duration
}

type Limits struct {
	ITLIncreasePercent       int
	TTFTIncreasePercent      int
	TTFTP99IncreasePercent   int
	ErrorRateIncreasePercent int
	OverflowPercent          int
	HitRateGapPoints         int
	WarmUpTolerancePercent   int
	MinHitRatePercent        int
	MinRequests              int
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
	if err := s.validateReplacement(); err != nil {
		return err
	}
	weight, weighted, warm := 0, false, false
	for i, step := range s.Steps {
		switch {
		case step.SetWeight != nil:
			weight, weighted, warm = *step.SetWeight, true, false
		case step.WarmUp != nil:
			if !weighted || weight == 0 {
				return fmt.Errorf("steps[%d]: waitFor needs an earlier setWeight above 0", i)
			}
			if step.WarmUp.Timeout <= s.plateauTime() {
				return fmt.Errorf("steps[%d]: waitFor.timeout must exceed %s, the time needed to observe a plateau", i, s.plateauTime())
			}
			warm = true
		case step.Analyze != nil:
			if !weighted || weight == 0 {
				return fmt.Errorf("steps[%d]: analyze needs an earlier setWeight above 0", i)
			}
			if weight == 100 {
				return fmt.Errorf("steps[%d]: analyze at weight 100 has no stable traffic to compare with", i)
			}
			if step.Analyze.Check == CheckLatency && !warm {
				return fmt.Errorf("steps[%d]: check %s needs a waitFor after the last setWeight, because TTFT depends on a warm cache", i, CheckLatency)
			}
			if err := s.validateSampling(*step.Analyze); err != nil {
				return fmt.Errorf("steps[%d]: analyze.%w", i, err)
			}
		default:
			return fmt.Errorf("steps[%d]: one of setWeight, waitFor, analyze is required", i)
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
	if err := s.validateSampling(s.Replacement.HealthCheck); err != nil {
		return fmt.Errorf("replacement.healthCheck.%w", err)
	}
	return nil
}

func (s Spec) validateSampling(check Analyze) error {
	if check.FailureLimit >= check.Count {
		return errors.New("failureLimit must be below count")
	}
	if sampling := s.samplingTime(check); check.Timeout <= sampling {
		return fmt.Errorf("timeout must exceed %s, the time its samples take", sampling)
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

func (s Spec) samplingTime(step Analyze) time.Duration {
	return s.Window + time.Duration(step.Count-1)*step.Interval
}

func (s Spec) warmUpBefore(index int) WarmUp {
	for _, step := range slices.Backward(s.Steps[:index]) {
		if step.WarmUp != nil {
			return *step.WarmUp
		}
	}
	return WarmUp{}
}

func (s Spec) stepsHash() string {
	hash := fnv.New64a()
	for _, step := range s.Steps {
		switch {
		case step.SetWeight != nil:
			fmt.Fprintf(hash, "weight%d;", *step.SetWeight)
		case step.WarmUp != nil:
			fmt.Fprintf(hash, "warm%+v;", *step.WarmUp)
		case step.Analyze != nil:
			fmt.Fprintf(hash, "analyze%+v;", *step.Analyze)
		}
	}
	return fmt.Sprintf("%016x", hash.Sum64())
}
