package controller

import (
	"maps"
	"math"
	"slices"
	"strconv"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/utils/ptr"

	"llm-d-rollout/api/v1alpha1"
	"llm-d-rollout/internal/adapter/prom"
	"llm-d-rollout/internal/rollout"
	"llm-d-rollout/internal/rollout/judge"
	"llm-d-rollout/internal/rollout/layout"
)

func toSpec(in v1alpha1.InferenceCanarySpec, profile rollout.MetricsProfile, presets Presets) rollout.Spec {
	spec := rollout.Spec{
		CanaryDeployment: in.Canary.DeploymentRef.Name,
		StableReplicas:   int(in.StableReplicas),
		Replacement: rollout.Replacement{
			MaxSurge:      int(ptr.Deref(in.Replacement.MaxSurge, 0)),
			WarmUpTimeout: in.Replacement.WarmUpTimeout.Duration,
			HealthCheck:   toAnalyze(healthCheck, v1alpha1.WarmUp{Timeout: in.Replacement.WarmUpTimeout}, in.Replacement.HealthCheck),
		},
		ProgressTimeout:   in.ProgressTimeout.Duration,
		DisruptionTimeout: in.StableDisruption.Timeout.Duration,
		Window:            in.Analysis.Window.Duration,
		Profile:           profile,
		Checks:            toChecks(in, presets),
		Limits: judge.Limits{
			OverflowPercent:        int(ptr.Deref(in.Analysis.MaxOverflowPercent, 0)),
			HitRateGapPoints:       int(ptr.Deref(in.Analysis.MaxHitRateGapPoints, 0)),
			WarmUpTolerancePercent: int(ptr.Deref(in.Analysis.WarmUpTolerancePercent, 0)),
			MinHitRatePercent:      int(ptr.Deref(in.StableDisruption.MinHitRatePercent, 0)),
			MinRequests:            int(in.Analysis.MinRequests),
		},
		KeepHistory: toInt(in.Promotion.KeepHistory),
		Paused:      in.Paused,
		Abort:       in.Abort,
	}
	for _, step := range in.Steps {
		spec.Steps = append(spec.Steps, toStep(step, presets))
	}
	return spec
}

func toMetricsProfile(name string, queries prom.Profile, problem error) rollout.MetricsProfile {
	if problem != nil {
		return rollout.MetricsProfile{Name: name, Problem: problem.Error()}
	}
	return rollout.MetricsProfile{Name: name, HitRate: queries.Defines(prom.HitRate), Signals: queries.Signals()}
}

func toStep(in v1alpha1.Step, presets Presets) rollout.Step {
	switch {
	case in.SetWeight != nil:
		return rollout.SetWeight(*in.SetWeight)
	case in.Pause != nil:
		return rollout.Pause(in.Pause.Duration)
	case in.Analyze != nil:
		warmUp := mergeWarmUp(presets.resolve(in.Analyze.Check, nil).WarmUp, in.Analyze.WarmUp)
		return toAnalyze(in.Analyze.Check, warmUp, in.Analyze.Sampling)
	default:
		return nil
	}
}

func toAnalyze(check string, warmUp v1alpha1.WarmUp, in v1alpha1.Sampling) rollout.Analyze {
	return rollout.Analyze{
		Check:        check,
		WarmUp:       rollout.WarmUp{Timeout: warmUp.Timeout.Duration, MinHitRatePercent: toInt(warmUp.MinHitRatePercent)},
		Interval:     in.Interval.Duration,
		Count:        int(in.Count),
		FailureLimit: int(ptr.Deref(in.FailureLimit, 0)),
		Timeout:      in.Timeout.Duration,
	}
}

// toChecks includes the unused checks of the resource, so that mistakes in them
// are reported.
func toChecks(in v1alpha1.InferenceCanarySpec, presets Presets) map[string]judge.Check {
	names := append(slices.Collect(maps.Keys(in.Analysis.Checks)), healthCheck)
	for _, step := range in.Steps {
		if step.Analyze != nil {
			names = append(names, step.Analyze.Check)
		}
	}
	checks := map[string]judge.Check{}
	for _, name := range names {
		checks[name] = toCheck(presets.resolve(name, in.Analysis.Checks).Criteria)
	}
	return checks
}

func toCheck(in v1alpha1.Check) judge.Check {
	var check judge.Check
	for _, name := range slices.Sorted(maps.Keys(in)) {
		criterion := in[name]
		check = append(check, judge.Criterion{
			Name:               name,
			Signal:             judge.Signal{Name: criterion.Signal, Quantile: ptr.Deref(criterion.Quantile, 0)},
			MaxIncreasePercent: toInt(criterion.MaxIncreasePercent),
			MaxIncreasePoints:  toInt(criterion.MaxIncreasePoints),
			CacheSensitive:     ptr.Deref(criterion.CacheSensitive, false),
			MinRequests:        int(ptr.Deref(criterion.MinRequests, 0)),
		})
	}
	return check
}

func toInt(in *int32) *int {
	if in == nil {
		return nil
	}
	return new(int(*in))
}

func toClassValues(in v1alpha1.ClassLabel) map[rollout.Class]string {
	return map[rollout.Class]string{
		rollout.ClassStable:  in.Stable,
		rollout.ClassCanary:  in.Canary,
		rollout.ClassOld:     in.Old,
		rollout.ClassPending: in.Pending,
	}
}

func toState(in v1alpha1.InferenceCanaryStatus) rollout.State {
	state := rollout.State{
		Phase:          rollout.Phase(in.Phase),
		Stable:         toRevision(in.Stable),
		Canary:         toRevision(in.Canary),
		Previous:       toRevision(in.Previous),
		Rejected:       toRevision(in.Rejected),
		Step:           int(in.CurrentStep),
		StepsHash:      in.StepsHash,
		StepStartedAt:  toTime(in.StepStartedAt),
		AppliedPercent: int(in.AppliedPercent),
		Split:          layout.Split(in.TrafficSplit),
		CanaryReplicas: int(in.CanaryReplicas),
		StableReplicas: int(in.StableReplicas),
		Replacement:    rollout.ReplacementStage(in.Replacement),
		AckedAt:        toTime(in.ShareAcknowledgedAt),
		WarmedAt:       toTime(in.WarmedAt),
		PausedAt:       toTime(in.PausedAt),
		LastSampleAt:   toTime(in.Samples.LastAt),
		Samples:        int(in.Samples.Completed),
		Failures:       int(in.Samples.Failed),
		Inconclusive:   int(in.Samples.Inconclusive),
		RollbackCause:  rollout.RollbackCause(in.RollbackCause),
		Reason:         in.Reason,

		RollbackUnacknowledged: in.RollbackUnacknowledged,

		StableInstances:   toInstances(in.StableInstances),
		StableSince:       toTime(in.StableSince),
		DisruptedAt:       toTime(in.DisruptedAt),
		BelowStableSince:  toTime(in.BelowStableSince),
		RouterInstances:   toInstances(in.RouterInstances),
		RouterRestartedAt: toTime(in.RouterRestartedAt),

		Protected: map[string]rollout.Protection{},
	}
	for deployment, protection := range in.Protected {
		state.Protected[deployment] = rollout.Protection(protection)
	}
	for _, revision := range in.History {
		state.History = append(state.History, rollout.Revision(revision))
	}
	if in.StableHitRatePercent != nil {
		state.StableHitRate = new(float64(*in.StableHitRatePercent) / 100)
	}
	if share, err := strconv.ParseFloat(in.ObservedShare, 64); err == nil {
		state.ObservedShare = &share
	}
	return state
}

func applyState(state rollout.State, out *v1alpha1.InferenceCanaryStatus) {
	out.Phase = string(state.Phase)
	out.Stable = fromRevision(state.Stable)
	out.Canary = fromRevision(state.Canary)
	out.Previous = fromRevision(state.Previous)
	out.Rejected = fromRevision(state.Rejected)
	out.CurrentStep = int32(state.Step)
	out.StepsHash = state.StepsHash
	out.StepStartedAt = fromTime(state.StepStartedAt)
	out.AppliedPercent = int32(state.AppliedPercent)
	out.TrafficSplit = string(state.Split)
	out.CanaryReplicas = int32(state.CanaryReplicas)
	out.StableReplicas = int32(state.StableReplicas)
	out.Replacement = string(state.Replacement)
	out.ShareAcknowledgedAt = fromTime(state.AckedAt)
	out.WarmedAt = fromTime(state.WarmedAt)
	out.PausedAt = fromTime(state.PausedAt)
	out.Samples = v1alpha1.SampleStatus{
		LastAt:       fromTime(state.LastSampleAt),
		Completed:    int32(state.Samples),
		Failed:       int32(state.Failures),
		Inconclusive: int32(state.Inconclusive),
	}
	out.RollbackCause = string(state.RollbackCause)
	out.Reason = state.Reason
	out.RollbackUnacknowledged = state.RollbackUnacknowledged
	out.StableInstances = fromInstances(state.StableInstances)
	out.StableSince = fromTime(state.StableSince)
	out.DisruptedAt = fromTime(state.DisruptedAt)
	out.StableHitRatePercent = nil
	if state.StableHitRate != nil {
		out.StableHitRatePercent = new(int32(math.Round(100 * *state.StableHitRate)))
	}
	out.BelowStableSince = fromTime(state.BelowStableSince)
	out.RouterInstances = fromInstances(state.RouterInstances)
	out.RouterRestartedAt = fromTime(state.RouterRestartedAt)
	out.Protected = map[string]v1alpha1.ProtectionStatus{}
	for deployment, protection := range state.Protected {
		out.Protected[deployment] = v1alpha1.ProtectionStatus(protection)
	}
	out.ObservedShare = ""
	if state.ObservedShare != nil {
		out.ObservedShare = strconv.FormatFloat(*state.ObservedShare, 'f', 3, 64)
	}
	out.History = nil
	for _, revision := range state.History {
		out.History = append(out.History, v1alpha1.RevisionStatus(revision))
	}
}

func toRevision(in *v1alpha1.RevisionStatus) *rollout.Revision {
	if in == nil {
		return nil
	}
	revision := rollout.Revision(*in)
	return &revision
}

func fromRevision(in *rollout.Revision) *v1alpha1.RevisionStatus {
	if in == nil {
		return nil
	}
	revision := v1alpha1.RevisionStatus(*in)
	return &revision
}

func toInstances(in []v1alpha1.PodInstance) []rollout.Instance {
	var instances []rollout.Instance
	for _, instance := range in {
		instances = append(instances, rollout.Instance(instance))
	}
	return instances
}

func fromInstances(in []rollout.Instance) []v1alpha1.PodInstance {
	var instances []v1alpha1.PodInstance
	for _, instance := range in {
		instances = append(instances, v1alpha1.PodInstance(instance))
	}
	return instances
}

func toTime(in *metav1.Time) time.Time {
	if in == nil {
		return time.Time{}
	}
	return in.Time
}

func fromTime(in time.Time) *metav1.Time {
	if in.IsZero() {
		return nil
	}
	return &metav1.Time{Time: in}
}
