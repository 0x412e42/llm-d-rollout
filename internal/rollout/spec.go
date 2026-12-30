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
	StableReplicas   int
	Steps            []Step
	ScaleDownDelay   time.Duration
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
	SetWeight *SetWeight
	WarmUp    *WarmUp
	Analyze   *Analyze
}

type SetWeight struct {
	Percent        int
	CanaryReplicas int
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
	TTFTP95IncreasePercent   int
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
	weight, weighted, warm := 0, false, false
	for i, step := range s.Steps {
		switch {
		case step.SetWeight != nil:
			if step.SetWeight.Percent > 0 && step.SetWeight.CanaryReplicas < 1 {
				return fmt.Errorf("steps[%d]: canaryReplicas must be at least 1 when setWeight is above 0", i)
			}
			weight, weighted, warm = step.SetWeight.Percent, true, false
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
			if step.Analyze.FailureLimit >= step.Analyze.Count {
				return fmt.Errorf("steps[%d]: failureLimit must be below count", i)
			}
			if sampling := s.samplingTime(*step.Analyze); step.Analyze.Timeout <= sampling {
				return fmt.Errorf("steps[%d]: analyze.timeout must exceed %s, the time its samples take", i, sampling)
			}
		default:
			return fmt.Errorf("steps[%d]: one of setWeight, waitFor, analyze is required", i)
		}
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
			fmt.Fprintf(hash, "weight%+v;", *step.SetWeight)
		case step.WarmUp != nil:
			fmt.Fprintf(hash, "warm%+v;", *step.WarmUp)
		case step.Analyze != nil:
			fmt.Fprintf(hash, "analyze%+v;", *step.Analyze)
		}
	}
	return fmt.Sprintf("%016x", hash.Sum64())
}
