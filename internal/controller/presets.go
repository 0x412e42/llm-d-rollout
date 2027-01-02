package controller

import (
	"cmp"
	"errors"
	"fmt"
	"maps"
	"os"
	"slices"

	"sigs.k8s.io/yaml"

	"llm-d-rollout/api/v1alpha1"
	"llm-d-rollout/internal/adapter/prom"
	"llm-d-rollout/internal/rollout/field"
)

// healthCheck names the preset that replacement.healthCheck uses.
const healthCheck = "Health"

type Preset struct {
	// Include names a preset whose criteria and warmUp apply unless set here.
	Include  string          `json:"include,omitempty"`
	WarmUp   v1alpha1.WarmUp `json:"warmUp,omitzero"`
	Criteria v1alpha1.Check  `json:"criteria,omitempty"`
}

type Presets map[string]Preset

func LoadPresets(path string, profiles prom.Profiles) (Presets, error) {
	content, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("read analysis presets: %w", err)
	}
	return ParsePresets(content, profiles)
}

func ParsePresets(content []byte, profiles prom.Profiles) (Presets, error) {
	var presets Presets
	if err := yaml.UnmarshalStrict(content, &presets); err != nil {
		return nil, fmt.Errorf("parse analysis presets: %w", err)
	}
	if _, found := presets[healthCheck]; !found {
		return nil, fmt.Errorf("the analysis preset %s is required, because replacement.healthCheck uses it", healthCheck)
	}
	var problems []error
	for _, name := range slices.Sorted(maps.Keys(presets)) {
		if err := presets.validate(name, profiles); err != nil {
			problems = append(problems, field.Prefix("analysis preset "+name+": ", err))
		}
	}
	return presets, errors.Join(problems...)
}

// validate accepts a preset that fits at least one profile, because a profile may
// leave out signals. The selected one is checked with each InferenceCanary.
func (p Presets) validate(name string, profiles prom.Profiles) error {
	chain := p.chain(name)
	last, found := p[chain[len(chain)-1]]
	switch {
	case !found:
		return fmt.Errorf("includes the unknown preset %s", chain[len(chain)-1])
	case last.Include != "":
		return fmt.Errorf("includes itself through %s", last.Include)
	}
	check := toCheck(p.resolve(name, nil).Criteria)
	if len(check) == 0 {
		return errors.New("has no criteria")
	}
	var misfits []error
	for _, profile := range slices.Sorted(maps.Keys(profiles)) {
		err := check.Validate(profile, profiles[profile].Signals())
		if err == nil {
			return nil
		}
		misfits = append(misfits, err)
	}
	return errors.Join(misfits...)
}

// chain lists a preset and those it includes, and stops before a repetition.
func (p Presets) chain(name string) []string {
	var chain []string
	for name != "" && !slices.Contains(chain, name) {
		chain = append(chain, name)
		name = p[name].Include
	}
	return chain
}

// resolve returns the preset with its includes and the overrides of each applied. A
// check without a preset consists of its overrides.
func (p Presets) resolve(name string, overrides map[string]v1alpha1.Check) Preset {
	resolved := Preset{Criteria: v1alpha1.Check{}}
	for _, part := range slices.Backward(p.chain(name)) {
		resolved.WarmUp = mergeWarmUp(resolved.WarmUp, p[part].WarmUp)
		for _, criteria := range []v1alpha1.Check{p[part].Criteria, overrides[part]} {
			for key, criterion := range criteria {
				resolved.Criteria[key] = mergeCriterion(resolved.Criteria[key], criterion)
			}
		}
	}
	return resolved
}

func mergeWarmUp(base, override v1alpha1.WarmUp) v1alpha1.WarmUp {
	return v1alpha1.WarmUp{
		Timeout:           cmp.Or(override.Timeout, base.Timeout),
		MinHitRatePercent: cmp.Or(override.MinHitRatePercent, base.MinHitRatePercent),
	}
}

func mergeCriterion(base, override v1alpha1.Criterion) v1alpha1.Criterion {
	return v1alpha1.Criterion{
		Signal:             cmp.Or(override.Signal, base.Signal),
		Quantile:           cmp.Or(override.Quantile, base.Quantile),
		MaxIncreasePercent: cmp.Or(override.MaxIncreasePercent, base.MaxIncreasePercent),
		MaxIncreasePoints:  cmp.Or(override.MaxIncreasePoints, base.MaxIncreasePoints),
		CacheSensitive:     cmp.Or(override.CacheSensitive, base.CacheSensitive),
		MinRequests:        cmp.Or(override.MinRequests, base.MinRequests),
	}
}
