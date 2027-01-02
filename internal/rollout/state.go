package rollout

import (
	"fmt"
	"slices"
	"strings"
	"time"
)

type Phase string

const (
	PhaseInitializing Phase = ""
	PhaseStable       Phase = "Stable"
	// PhasePreparing waits until the router pins canary, old, and pending pods
	// to zero, before any canary pod is labeled.
	PhasePreparing   Phase = "Preparing"
	PhaseProgressing Phase = "Progressing"
	// PhasePromoting replaces the remaining stable pods.
	PhasePromoting Phase = "Promoting"
	// PhaseSwitching relabels the canary stable and the previous stable old.
	PhaseSwitching   Phase = "Switching"
	PhaseRollingBack Phase = "RollingBack"
	PhaseRolledBack  Phase = "RolledBack"
)

var Phases = []Phase{
	PhaseStable, PhasePreparing, PhaseProgressing, PhasePromoting,
	PhaseSwitching, PhaseRollingBack, PhaseRolledBack,
}

// abortable reports whether the previous version still serves as stable.
func (p Phase) abortable() bool {
	return p == PhasePreparing || p == PhaseProgressing || p == PhasePromoting
}

// Active reports whether a rollout or a rollback is in progress.
func (p Phase) Active() bool {
	return p != PhaseInitializing && p != PhaseStable && p != PhaseRolledBack
}

// needsValidSpec is false for the phases that must finish even if the spec is
// broken by a later edit.
func (p Phase) needsValidSpec() bool {
	return p != PhaseRollingBack && p != PhaseSwitching
}

type RollbackCause string

const (
	CauseAborted            RollbackCause = "Aborted"
	CauseAckTimeout         RollbackCause = "AckTimeout"
	CauseAnalysisFailed     RollbackCause = "AnalysisFailed"
	CauseCanaryMissing      RollbackCause = "CanaryMissing"
	CauseInsufficientData   RollbackCause = "InsufficientData"
	CauseProgressTimeout    RollbackCause = "ProgressTimeout"
	CauseSuperseded         RollbackCause = "Superseded"
	CauseWarmUpTimeout      RollbackCause = "WarmUpTimeout"
	CauseRouterWarmUpFailed RollbackCause = "RouterWarmUpFailed"
	CauseStableWarmUpFailed RollbackCause = "StableWarmUpFailed"
)

var nonRejecting = []RollbackCause{CauseAckTimeout, CauseInsufficientData, CauseRouterWarmUpFailed, CauseStableWarmUpFailed, CauseWarmUpTimeout}

func (c RollbackCause) Rejects() bool {
	return !slices.Contains(nonRejecting, c)
}

type Revision struct {
	Deployment string
	Version    string
	// SourceCommit and ImageTag are only shown.
	SourceCommit string
	ImageTag     string
}

func (r *Revision) is(deployment string) bool {
	return r != nil && r.Deployment == deployment
}

func (r *Revision) matches(deployment Deployment) bool {
	return r.is(deployment.Name) && r.Version == deployment.Version
}

func (r *Revision) String() string {
	var source []string
	if r.SourceCommit != "" {
		source = append(source, "commit "+r.SourceCommit)
	}
	if r.ImageTag != "" {
		source = append(source, "image tag "+r.ImageTag)
	}
	if len(source) == 0 {
		return "version " + r.Version
	}
	return fmt.Sprintf("version %s (%s)", r.Version, strings.Join(source, ", "))
}

// State is everything the rollout remembers between ticks. A decision is only
// recorded here; the tick after it is persisted carries it out.
type State struct {
	Phase    Phase
	Stable   *Revision
	Canary   *Revision
	Previous *Revision
	// Rejected is the last rolled-back canary, which is not retried.
	Rejected *Revision
	// History lists retired revisions, newest first.
	History []Revision

	Step          int
	StepsHash     string
	StepStartedAt time.Time
	// AppliedPercent is rounded unless Split is SplitPercent.
	AppliedPercent int
	Split          Split
	CanaryReplicas int
	StableReplicas int
	Replacement    ReplacementStage
	AckedAt        time.Time
	WarmedAt       time.Time
	PausedAt       time.Time

	LastSampleAt  time.Time
	Samples       int
	Failures      int
	Inconclusive  int
	ObservedShare *float64

	// StableInstances are the stable pods known so far; any other one starts
	// with a cold cache.
	StableInstances []Instance
	// StableSince is when the stable pods last changed, or when a hold for a cold
	// cache or low traffic last ended. Earlier windows are not compared.
	StableSince time.Time
	// DisruptedAt is when the current hold for cold stable pods began. Every
	// rollout starts with one.
	DisruptedAt time.Time
	// StableHitRate is the cache hit rate before DisruptedAt, or nil if there was
	// too little data to tell.
	StableHitRate *float64
	// BelowStableSince is when the current hold for a low canary hit rate began.
	BelowStableSince time.Time

	// RouterInstances are the router pods that have been Ready. Any other one
	// starts without an index of the caches.
	RouterInstances []Instance
	// RouterRestartedAt is when a router pod last started, until the hit rates
	// have settled again.
	RouterRestartedAt time.Time

	// Protected holds the marks last set on each Deployment.
	Protected map[string]Protection

	RollbackCause RollbackCause
	Reason        string
	// RollbackUnacknowledged means that the router stopped confirming shares.
	RollbackUnacknowledged bool
}

type Event struct {
	Warning bool
	Reason  string
	Message string
}

type MetricsCheck struct {
	Problem string
}

type Outcome struct {
	State         State
	Events        []Event
	Message       string
	Blocked       bool
	UnlabeledPods int
	// RouterCold is set while the current check waits after a router restart.
	RouterCold bool
	// MetricsCheck is nil unless this tick checked the signals.
	MetricsCheck *MetricsCheck
	RequeueAfter time.Duration
}
