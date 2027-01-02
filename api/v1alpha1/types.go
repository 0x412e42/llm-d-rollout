package v1alpha1

import metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"

// InferenceCanary rolls out model-server versions in an InferencePool by
// driving the traffic split of the Endpoint Picker's rollout screener.
// +kubebuilder:object:root=true
// +kubebuilder:subresource:status
// +kubebuilder:resource:shortName=icanary
// +kubebuilder:printcolumn:name="Phase",type=string,JSONPath=`.status.phase`
// +kubebuilder:printcolumn:name="Step",type=integer,JSONPath=`.status.currentStep`
// +kubebuilder:printcolumn:name="Percent",type=integer,JSONPath=`.status.appliedPercent`
// +kubebuilder:printcolumn:name="Stable",type=string,JSONPath=`.status.stable.version`
// +kubebuilder:printcolumn:name="Canary",type=string,JSONPath=`.status.canary.version`
// +kubebuilder:printcolumn:name="Message",type=string,JSONPath=`.status.message`
type InferenceCanary struct {
	metav1.TypeMeta   `json:",inline"`
	metav1.ObjectMeta `json:"metadata,omitempty"`

	Spec   InferenceCanarySpec   `json:"spec"`
	Status InferenceCanaryStatus `json:"status,omitempty"`
}

// +kubebuilder:object:root=true
type InferenceCanaryList struct {
	metav1.TypeMeta `json:",inline"`
	metav1.ListMeta `json:"metadata,omitempty"`
	Items           []InferenceCanary `json:"items"`
}

// +kubebuilder:validation:XValidation:rule="self.replacement.maxSurge > 0 || self.stableReplicas > 1",message="maxSurge 0 needs stableReplicas of at least 2, or no pod is left to serve",fieldPath=".replacement.maxSurge"
type InferenceCanarySpec struct {
	EPP EPPReference `json:"epp"`

	// VersionLabel must equal the screener's revisionGating.revisionLabelKey.
	// +kubebuilder:validation:MinLength=1
	VersionLabel string `json:"versionLabel"`

	// +kubebuilder:default={key: "track", stable: "stable", canary: "canary", old: "old", pending: "pending"}
	ClassLabel ClassLabel `json:"classLabel,omitempty"`

	Canary CanaryReference `json:"canary"`

	// StableReplicas is the number of pods of both versions together. During a
	// rollout, canary pods replace stable pods one at a time.
	// +kubebuilder:validation:Minimum=1
	StableReplicas int32 `json:"stableReplicas"`

	// +kubebuilder:validation:MinItems=1
	// +kubebuilder:validation:MaxItems=50
	Steps []Step `json:"steps"`

	// +kubebuilder:default={}
	Metrics Metrics `json:"metrics,omitempty"`

	// +kubebuilder:default={}
	Analysis Analysis `json:"analysis,omitempty"`

	// +kubebuilder:default={}
	Replacement Replacement `json:"replacement,omitempty"`

	// +kubebuilder:default={}
	Promotion Promotion `json:"promotion,omitempty"`

	// ProgressTimeout bounds waiting for canary pods and for the router to
	// apply a share. Exceeding it rolls back.
	// +kubebuilder:default="30m"
	// +kubebuilder:validation:XValidation:rule="duration(self) > duration('0s')",message="must be positive"
	// +optional
	ProgressTimeout metav1.Duration `json:"progressTimeout,omitzero"`

	// +kubebuilder:default={}
	StableDisruption StableDisruption `json:"stableDisruption,omitempty"`

	// Paused holds the rollout at its current share.
	Paused bool `json:"paused,omitempty"`

	// Abort rolls back until traffic has switched to the new version; after
	// that it only keeps the next rollout from starting.
	Abort bool `json:"abort,omitempty"`
}

// StableDisruption covers stable pods that start or restart during a rollout,
// and all of them before its first step. The rollout holds until their cache is
// warm.
type StableDisruption struct {
	// Timeout rolls back when the cache has not warmed up. It also bounds the
	// wait for the hit rates to settle after a router restart.
	// +kubebuilder:default="1h"
	// +kubebuilder:validation:XValidation:rule="duration(self) > duration('0s')",message="must be positive"
	// +optional
	Timeout metav1.Duration `json:"timeout,omitzero"`
	// MinHitRatePercent is the cache hit rate all stable pods together must
	// reach, relative to their hit rate before the disruption. 0 only waits for a
	// plateau, and so does the hold before the first step.
	// +kubebuilder:default=80
	// +kubebuilder:validation:Minimum=0
	// +kubebuilder:validation:Maximum=100
	MinHitRatePercent *int32 `json:"minHitRatePercent,omitempty"`
}

type EPPReference struct {
	ConfigMap ConfigMapKey `json:"configMap"`

	// ScreenerName is required only when the config has several rollout screeners.
	ScreenerName string `json:"screenerName,omitempty"`
}

type ConfigMapKey struct {
	// +kubebuilder:validation:MinLength=1
	Name string `json:"name"`
	// +kubebuilder:default=default-plugins.yaml
	Key string `json:"key,omitempty"`
}

// ClassLabel names the pod label, and its values, that split traffic.
// +kubebuilder:validation:XValidation:rule="[self.stable, self.canary, self.old, self.pending].all(a, [self.stable, self.canary, self.old, self.pending].exists_one(b, a == b))",message="class values must be distinct"
type ClassLabel struct {
	// +kubebuilder:default=track
	// +kubebuilder:validation:MaxLength=317
	Key string `json:"key,omitempty"`
	// +kubebuilder:default=stable
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=63
	Stable string `json:"stable,omitempty"`
	// +kubebuilder:default=canary
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=63
	Canary string `json:"canary,omitempty"`
	// +kubebuilder:default=old
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=63
	Old string `json:"old,omitempty"`
	// Pending is the value pod templates carry.
	// +kubebuilder:default=pending
	// +kubebuilder:validation:MinLength=1
	// +kubebuilder:validation:MaxLength=63
	Pending string `json:"pending,omitempty"`
}

type CanaryReference struct {
	DeploymentRef DeploymentReference `json:"deploymentRef"`
}

type DeploymentReference struct {
	// +kubebuilder:validation:MinLength=1
	Name string `json:"name"`
}

// Step is one action. Steps run in order.
// +kubebuilder:validation:XValidation:rule="[has(self.setWeight), has(self.pause), has(self.analyze)].exists_one(s, s)",message="exactly one of setWeight, pause, analyze is required"
type Step struct {
	// SetWeight is the canary's percent of traffic. From one pod's share upwards,
	// the canary gets that percent of stableReplicas, rounded up, and the share its
	// pods have. Below, one canary pod gets exactly this percent.
	// +kubebuilder:validation:Minimum=0
	// +kubebuilder:validation:Maximum=100
	SetWeight *int32 `json:"setWeight,omitempty"`
	// Pause waits this long, for example 10m.
	// +kubebuilder:validation:XValidation:rule="duration(self) > duration('0s')",message="must be positive"
	Pause   *metav1.Duration `json:"pause,omitempty"`
	Analyze *Analyze         `json:"analyze,omitempty"`
}

type Analyze struct {
	// Check names a preset of the controller chart or a check in analysis.checks.
	// Overflow, and a canary that gets no requests, fail every check.
	// +kubebuilder:default=Health
	// +kubebuilder:validation:MinLength=1
	Check string `json:"check,omitempty"`
	// WarmUp bounds the wait for a warm canary cache before the first sample. It
	// has no effect if no criterion of the check is cache-sensitive.
	// +optional
	WarmUp   WarmUp `json:"warmUp,omitzero"`
	Sampling `json:",inline"`
}

// WarmUp fields that are not set come from the preset of the check.
type WarmUp struct {
	// Timeout rolls back when the canary's cache hit rate has not reached a plateau
	// that is high enough. It also bounds how long the samples may be held because
	// of a low hit rate.
	// +kubebuilder:validation:XValidation:rule="duration(self) > duration('0s')",message="must be positive"
	// +optional
	Timeout metav1.Duration `json:"timeout,omitzero"`
	// MinHitRatePercent is the cache hit rate the canary must reach, relative to
	// stable. 0 accepts any plateau.
	// +kubebuilder:validation:Minimum=0
	// +kubebuilder:validation:Maximum=100
	MinHitRatePercent *int32 `json:"minHitRatePercent,omitempty"`
}

// +kubebuilder:validation:XValidation:rule="self.failureLimit < self.count",message="failureLimit must be below count"
type Sampling struct {
	// +kubebuilder:default="30s"
	// +kubebuilder:validation:XValidation:rule="duration(self) > duration('0s')",message="must be positive"
	// +optional
	Interval metav1.Duration `json:"interval,omitzero"`
	// Count is the number of samples. Inconclusive samples do not count.
	// +kubebuilder:default=5
	// +kubebuilder:validation:Minimum=1
	Count int32 `json:"count,omitempty"`
	// FailureLimit is how many samples may fail.
	// +kubebuilder:default=1
	// +kubebuilder:validation:Minimum=0
	FailureLimit *int32 `json:"failureLimit,omitempty"`
	// Timeout rolls back when there were too few samples that count. It starts
	// again when a hold restarts the step, and stops while the rollout is paused.
	// +kubebuilder:default="1h"
	// +kubebuilder:validation:XValidation:rule="duration(self) > duration('0s')",message="must be positive"
	// +optional
	Timeout metav1.Duration `json:"timeout,omitzero"`
}

type Metrics struct {
	// Profile names the set of PromQL queries for the model server, one of
	// metricsProfiles in the values of the controller chart.
	// +kubebuilder:default=vllm
	// +kubebuilder:validation:MinLength=1
	Profile string `json:"profile,omitempty"`
	// Signals adds PromQL queries to the profile, or replaces those of the same name.
	// They use the same template variables. An empty query removes the signal.
	Signals map[string]string `json:"signals,omitempty"`
}

type Analysis struct {
	// Window is the range of each metric sample.
	// +kubebuilder:default="1m"
	// +kubebuilder:validation:XValidation:rule="duration(self) > duration('0s')",message="must be positive"
	// +optional
	Window metav1.Duration `json:"window,omitzero"`
	// MinRequests is needed per version and window for a sample to count.
	// +kubebuilder:default=20
	// +kubebuilder:validation:Minimum=1
	MinRequests int32 `json:"minRequests,omitempty"`
	// Checks changes or adds criteria of the presets in the controller chart, and
	// declares further checks. Changes of a preset also apply to the presets that
	// include it, and those of Health to replacement.healthCheck.
	Checks map[string]Check `json:"checks,omitempty"`
	// MaxOverflowPercent bounds canary requests sent away because it was full.
	// +kubebuilder:default=5
	// +kubebuilder:validation:Minimum=0
	MaxOverflowPercent *int32 `json:"maxOverflowPercent,omitempty"`
	// MaxHitRateGapPoints is how far, in percentage points, the canary's cache
	// hit rate may be below stable for a cache-sensitive criterion to fail a sample.
	// Beyond that, cache misses can explain it, and the sample is inconclusive.
	// +kubebuilder:default=3
	// +kubebuilder:validation:Minimum=0
	// +kubebuilder:validation:Maximum=100
	MaxHitRateGapPoints *int32 `json:"maxHitRateGapPoints,omitempty"`
	// WarmUpTolerancePercent is how far, in percentage points, the hit rate
	// may move over three windows and still count as a plateau.
	// +kubebuilder:default=5
	// +kubebuilder:validation:Minimum=0
	WarmUpTolerancePercent *int32 `json:"warmUpTolerancePercent,omitempty"`
}

// Check maps the name of each criterion to it.
type Check map[string]Criterion

// Criterion bounds how much worse a signal may be on the canary than on stable. In
// a criterion of a preset, fields that are not set keep their value.
type Criterion struct {
	// Signal is a signal of the metrics profile or of metrics.signals.
	// +kubebuilder:validation:MinLength=1
	Signal string `json:"signal,omitempty"`
	// Quantile is required if the query of the signal uses {{.Quantile}}, and not
	// allowed otherwise.
	// +kubebuilder:validation:Minimum=0
	// +kubebuilder:validation:ExclusiveMinimum=true
	// +kubebuilder:validation:Maximum=1
	// +kubebuilder:validation:ExclusiveMaximum=true
	Quantile *float64 `json:"quantile,omitempty"`
	// MaxIncreasePercent is relative to stable. Exactly one of maxIncreasePercent
	// and maxIncreasePoints is required.
	// +kubebuilder:validation:Minimum=0
	MaxIncreasePercent *int32 `json:"maxIncreasePercent,omitempty"`
	// MaxIncreasePoints is in percentage points, for signals that are a rate from 0
	// to 1. A margin for noise is added.
	// +kubebuilder:validation:Minimum=0
	MaxIncreasePoints *int32 `json:"maxIncreasePoints,omitempty"`
	// CacheSensitive criteria make analyze wait for a warm canary cache first, and do
	// not fail a sample while the canary's hit rate is more than
	// analysis.maxHitRateGapPoints below stable.
	CacheSensitive *bool `json:"cacheSensitive,omitempty"`
	// MinRequests is needed per version and window, or the criterion is skipped.
	// +kubebuilder:validation:Minimum=0
	MinRequests *int32 `json:"minRequests,omitempty"`
}

// Replacement covers replacing stable pods by canary pods, one at a time.
type Replacement struct {
	// MaxSurge is how many pods may run above stableReplicas. With 1, a stable pod
	// leaves once the new canary pod is Ready. With 0, it leaves first, and one pod
	// less serves until the canary pod is Ready.
	// +kubebuilder:default=1
	// +kubebuilder:validation:Minimum=0
	// +kubebuilder:validation:Maximum=1
	MaxSurge *int32 `json:"maxSurge,omitempty"`
	// WarmUpTimeout bounds the wait for a plateau of the canary's hit rate between
	// two replacements. After it, the rollout continues with a warning.
	// +kubebuilder:default="10m"
	// +kubebuilder:validation:XValidation:rule="duration(self) > duration('0s')",message="must be positive"
	// +optional
	WarmUpTimeout metav1.Duration `json:"warmUpTimeout,omitzero"`
	// HealthCheck samples the check Health between two replacements.
	// +kubebuilder:default={interval: "15s", count: 3, failureLimit: 1}
	// +optional
	HealthCheck Sampling `json:"healthCheck,omitzero"`
}

type Promotion struct {
	// KeepHistory is how many replaced Deployments to keep at zero replicas;
	// older ones are deleted. Unset never deletes.
	// +kubebuilder:validation:Minimum=0
	KeepHistory *int32 `json:"keepHistory,omitempty"`
}

type RevisionStatus struct {
	Deployment string `json:"deployment"`
	Version    string `json:"version"`
	// SourceCommit and ImageTag repeat the annotations rollout.llm-d.ai/source-commit
	// and rollout.llm-d.ai/image-tag of the Deployment. No decision depends on them.
	SourceCommit string `json:"sourceCommit,omitempty"`
	ImageTag     string `json:"imageTag,omitempty"`
}

// InferenceCanaryStatus is written only by the controller and is sufficient to
// resume a rollout after a restart.
type InferenceCanaryStatus struct {
	ObservedGeneration int64  `json:"observedGeneration,omitempty"`
	Phase              string `json:"phase,omitempty"`
	Message            string `json:"message,omitempty"`
	// RollbackCause is why the last rollback happened: Aborted, AckTimeout,
	// AnalysisFailed, CanaryMissing, InsufficientData, ProgressTimeout,
	// RouterWarmUpFailed, StableWarmUpFailed, Superseded, or WarmUpTimeout.
	RollbackCause string `json:"rollbackCause,omitempty"`
	// Reason describes the last rollback in detail.
	Reason string `json:"reason,omitempty"`
	// RollbackUnacknowledged is set once EPP did not confirm a share in time, and
	// the rollback no longer waits for it.
	RollbackUnacknowledged bool `json:"rollbackUnacknowledged,omitempty"`

	Stable   *RevisionStatus `json:"stable,omitempty"`
	Canary   *RevisionStatus `json:"canary,omitempty"`
	Previous *RevisionStatus `json:"previous,omitempty"`
	// Rejected is the last rolled-back version. It is not retried until its
	// version label or the deploymentRef changes. The causes AckTimeout,
	// InsufficientData, RouterWarmUpFailed, StableWarmUpFailed and WarmUpTimeout
	// reject nothing.
	Rejected *RevisionStatus  `json:"rejected,omitempty"`
	History  []RevisionStatus `json:"history,omitempty"`

	CurrentStep int32  `json:"currentStep"`
	StepsHash   string `json:"stepsHash,omitempty"`
	// AppliedPercent is the canary's share that was set, rounded.
	AppliedPercent int32 `json:"appliedPercent"`
	// TrafficSplit is Percent while the canary has a fixed percent, Pods while the
	// router splits by Ready pods, and Handover between the two.
	TrafficSplit string `json:"trafficSplit,omitempty"`
	// CanaryReplicas and StableReplicas are what the controller scales to.
	CanaryReplicas int32 `json:"canaryReplicas,omitempty"`
	StableReplicas int32 `json:"stableReplicas,omitempty"`
	// Replacement is Unchecked if no analysis has passed since the last change of
	// the pods or the share, and WarmingUp or Checking while the check between two
	// replacements runs. During a rollback, it is Checking while EPP has to confirm
	// the share.
	Replacement string `json:"replacement,omitempty"`
	// ObservedShare is the canary's fraction of requests, before overflow, in the
	// last sample with enough of them. It is a diagnostic: with affinity it
	// depends on the keys and may stay away from appliedPercent.
	ObservedShare string `json:"observedShare,omitempty"`
	// UnlabeledPods counts pods in the screener scope that get no traffic
	// because they belong to no active version yet.
	UnlabeledPods int32 `json:"unlabeledPods"`

	// HitRateGates is Off if the metrics profile has no hit rate. Then nothing
	// waits for a warm cache, and cache-sensitive criteria always fail a sample.
	HitRateGates string `json:"hitRateGates,omitempty"`

	StepStartedAt       *metav1.Time `json:"stepStartedAt,omitempty"`
	ShareAcknowledgedAt *metav1.Time `json:"shareAcknowledgedAt,omitempty"`
	WarmedAt            *metav1.Time `json:"warmedAt,omitempty"`
	PausedAt            *metav1.Time `json:"pausedAt,omitempty"`

	// StableInstances are the stable pods known so far. Any other one is cold
	// and holds the rollout.
	StableInstances []PodInstance `json:"stableInstances,omitempty"`
	// StableSince is when the stable pods last changed, or when a hold for a cold
	// cache or low traffic last ended. Earlier windows are not compared.
	StableSince *metav1.Time `json:"stableSince,omitempty"`
	// DisruptedAt is when the rollout began to wait for a warm stable cache.
	DisruptedAt *metav1.Time `json:"disruptedAt,omitempty"`
	// StableHitRatePercent is the cache hit rate before DisruptedAt. It is missing
	// if there was too little data.
	StableHitRatePercent *int32 `json:"stableHitRatePercent,omitempty"`
	// BelowStableSince is when the current hold for a low canary hit rate began.
	BelowStableSince *metav1.Time `json:"belowStableSince,omitempty"`

	// RouterInstances are the router pods that have been Ready. Any other one
	// holds the current check.
	RouterInstances []PodInstance `json:"routerInstances,omitempty"`
	// RouterRestartedAt is when a router pod last started, until the hit rates
	// have settled again.
	RouterRestartedAt *metav1.Time `json:"routerRestartedAt,omitempty"`

	// Protected holds the marks last set on each Deployment. A mark that was
	// removed by hand is not set again until the next rollout.
	Protected map[string]ProtectionStatus `json:"protected,omitempty"`

	Samples SampleStatus `json:"samples,omitempty"`

	// +listType=map
	// +listMapKey=type
	Conditions []metav1.Condition `json:"conditions,omitempty"`
}

type PodInstance struct {
	Name     string `json:"name"`
	UID      string `json:"uid"`
	Restarts int32  `json:"restarts"`
}

type ProtectionStatus struct {
	Deletion       bool `json:"deletion,omitempty"`
	TemplateChange bool `json:"templateChange,omitempty"`
}

type SampleStatus struct {
	LastAt       *metav1.Time `json:"lastAt,omitempty"`
	Completed    int32        `json:"completed,omitempty"`
	Failed       int32        `json:"failed,omitempty"`
	Inconclusive int32        `json:"inconclusive,omitempty"`
}
