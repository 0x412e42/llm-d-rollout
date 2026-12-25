package controller

import (
	"strconv"
	"time"

	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

	"llm-d-rollout/api/v1alpha1"
	"llm-d-rollout/internal/rollout"
)

func toSpec(in v1alpha1.InferenceCanarySpec) rollout.Spec {
	spec := rollout.Spec{
		CanaryDeployment: in.Canary.DeploymentRef.Name,
		StableReplicas:   int(in.StableReplicas),
		ScaleDownDelay:   in.Promotion.ScaleDownDelay.Duration,
		ProgressTimeout:  in.ProgressTimeout.Duration,
		Window:           in.Analysis.Window.Duration,
		Limits: rollout.Limits{
			ITLIncreasePercent:       int(in.Analysis.MaxITLIncreasePercent),
			TTFTIncreasePercent:      int(in.Analysis.MaxTTFTIncreasePercent),
			ErrorRateIncreasePercent: int(in.Analysis.MaxErrorRateIncreasePercent),
			OverflowPercent:          int(in.Analysis.MaxOverflowPercent),
			ShareGapPercent:          int(in.Analysis.MaxShareGapPercent),
			WarmUpTolerancePercent:   int(in.Analysis.WarmUpTolerancePercent),
			MinRequests:              int(in.Analysis.MinRequests),
		},
		Paused: in.Paused,
		Abort:  in.Abort,
	}
	if in.Promotion.KeepHistory != nil {
		keep := int(*in.Promotion.KeepHistory)
		spec.KeepHistory = &keep
	}
	for _, step := range in.Steps {
		spec.Steps = append(spec.Steps, toStep(step))
	}
	return spec
}

func toStep(in v1alpha1.Step) rollout.Step {
	switch {
	case in.SetWeight != nil:
		weight := rollout.SetWeight{Percent: int(*in.SetWeight)}
		if in.CanaryReplicas != nil {
			weight.CanaryReplicas = int(*in.CanaryReplicas)
		}
		return rollout.Step{SetWeight: &weight}
	case in.WaitFor != nil:
		return rollout.Step{WarmUp: &rollout.WarmUp{Interval: in.WaitFor.Interval.Duration, Timeout: in.WaitFor.Timeout.Duration}}
	case in.Analyze != nil:
		return rollout.Step{Analyze: &rollout.Analyze{
			Check:        rollout.Check(in.Analyze.Check),
			Interval:     in.Analyze.Interval.Duration,
			Count:        int(in.Analyze.Count),
			FailureLimit: int(in.Analyze.FailureLimit),
		}}
	default:
		return rollout.Step{}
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
		AckedAt:        toTime(in.ShareAcknowledgedAt),
		WarmedAt:       toTime(in.WarmedAt),
		SwitchedAt:     toTime(in.SwitchedAt),
		PausedAt:       toTime(in.PausedAt),
		LastSampleAt:   toTime(in.Samples.LastAt),
		Samples:        int(in.Samples.Completed),
		Failures:       int(in.Samples.Failed),
		Inconclusive:   int(in.Samples.Inconclusive),
		Reason:         in.Reason,
	}
	for _, revision := range in.History {
		state.History = append(state.History, rollout.Revision(revision))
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
	out.ShareAcknowledgedAt = fromTime(state.AckedAt)
	out.WarmedAt = fromTime(state.WarmedAt)
	out.SwitchedAt = fromTime(state.SwitchedAt)
	out.PausedAt = fromTime(state.PausedAt)
	out.Samples = v1alpha1.SampleStatus{
		LastAt:       fromTime(state.LastSampleAt),
		Completed:    int32(state.Samples),
		Failed:       int32(state.Failures),
		Inconclusive: int32(state.Inconclusive),
	}
	out.Reason = state.Reason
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
