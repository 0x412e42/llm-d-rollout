package rollout

import (
	"encoding/json"
	"errors"
	"fmt"
	"hash/fnv"
	"maps"
	"slices"
	"time"

	"llm-d-rollout/internal/rollout/field"
	"llm-d-rollout/internal/rollout/judge"
	"llm-d-rollout/internal/rollout/layout"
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
	Checks            Checks
	Limits            judge.Limits
	Paused            bool
	Abort             bool
}

type Checks map[string]judge.Check

type MetricsProfile struct {
	Name    string
	Problem string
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

func (s Spec) Validate() error {
	return errors.Join(
		s.Profile.validate(),
		field.Prefix("analysis.checks.", s.Checks.validate(s.Profile)),
		field.Prefix("stableDisruption.", exceedsPlateau("timeout", s.DisruptionTimeout, s.Window)),
		field.Prefix("replacement.", s.Replacement.validate(s.Window)),
		s.validateSteps(),
	)
}

func (s Spec) validateSteps() error {
	var problems []error
	for i, step := range s.Steps {
		if step == nil {
			problems = append(problems, fmt.Errorf("steps[%d] needs one of setWeight, pause, analyze", i))
			continue
		}
		problems = append(problems, field.Prefix(fmt.Sprintf("steps[%d].", i), step.validate(s.Checks, s.Window, s.Steps[:i])))
	}
	return errors.Join(problems...)
}

func (c Checks) validate(profile MetricsProfile) error {
	var problems []error
	for _, name := range slices.Sorted(maps.Keys(c)) {
		if len(c[name]) == 0 {
			problems = append(problems, fmt.Errorf("%s has no criteria, neither here nor in the presets of the controller", name))
			continue
		}
		problems = append(problems, field.Prefix(name+".", c[name].Validate(profile.Name, profile.Signals)))
	}
	return errors.Join(problems...)
}

func (r Replacement) validate(window time.Duration) error {
	return errors.Join(
		exceedsPlateau("warmUpTimeout", r.WarmUpTimeout, window),
		field.Prefix("healthCheck.", r.HealthCheck.validateTimeout(window)),
	)
}

func exceedsPlateau(name string, timeout, window time.Duration) error {
	if plateau := plateauTime(window); timeout <= plateau {
		return fmt.Errorf("%s must exceed %s, the time needed to observe a plateau", name, plateau)
	}
	return nil
}

func (p MetricsProfile) validate() error {
	if p.Problem != "" {
		return errors.New(p.Problem)
	}
	return nil
}

func (s Spec) pool() layout.Pool {
	return layout.Pool{Replicas: s.StableReplicas, MaxSurge: s.Replacement.MaxSurge}
}

func (s Spec) plateauTime() time.Duration {
	return plateauTime(s.Window)
}

func plateauTime(window time.Duration) time.Duration {
	return judge.WarmUpWindows * window
}

func (s Spec) signals() []judge.Signal {
	criteria := slices.Clone(s.Checks[s.Replacement.HealthCheck.Check])
	for _, step := range s.Steps {
		if analyze, ok := step.(Analyze); ok {
			criteria = append(criteria, s.Checks[analyze.Check]...)
		}
	}
	return criteria.Signals()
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
