package rollout

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"time"
)

const (
	pollInterval = 5 * time.Second
	idleInterval = 30 * time.Second
	immediately  = time.Millisecond

	rollbackAckTimeout = 2 * time.Minute
)

type Machine struct {
	Router   TrafficRouter
	Metrics  Metrics
	Workload Workload
	Now      func() time.Time
}

// Tick carries out the effects of state and takes at most one decision. The
// caller must persist Outcome.State before the next Tick. On an error it is
// safe to call Tick again with the same state.
func (m Machine) Tick(ctx context.Context, spec Spec, state State) (Outcome, error) {
	if err := spec.Validate(); err != nil && !spec.Abort && state.Phase.needsValidSpec() {
		outcome := Outcome{State: state, Blocked: true, Message: err.Error(), RequeueAfter: idleInterval}
		if err := spec.Profile.validate(); err != nil {
			outcome.MetricsCheck = &MetricsCheck{Problem: err.Error()}
		}
		return outcome, nil
	}
	snapshot, err := m.Workload.Snapshot(ctx)
	if err != nil {
		return Outcome{State: state}, fmt.Errorf("observe workload: %w", err)
	}
	state.History = slices.Clone(state.History)
	t := &tick{Machine: m, spec: spec, state: state, snapshot: snapshot, now: m.Now()}
	t.resolve()
	if err := t.run(ctx); err != nil {
		return Outcome{State: state, UnlabeledPods: t.out.UnlabeledPods}, err
	}
	t.out.State = t.state
	return t.out, nil
}

type tick struct {
	Machine
	spec     Spec
	state    State
	snapshot Snapshot
	stable   Deployment
	canary   Deployment
	now      time.Time
	out      Outcome
}

func (t *tick) resolve() {
	t.stable = t.deploymentOf(t.state.Stable)
	t.canary = t.deploymentOf(t.state.Canary)
}

func (t *tick) deploymentOf(revision *Revision) Deployment {
	if revision == nil {
		return Deployment{}
	}
	return t.snapshot.Deployments[revision.Deployment]
}

func (t *tick) run(ctx context.Context) error {
	if t.state.Stable == nil {
		t.adoptStable()
		return nil
	}
	if t.state.Phase.abortable() {
		if cause, message := t.interruption(); cause != "" {
			t.rollBack(cause, message)
			return nil
		}
	}
	if err := t.enforce(ctx); err != nil {
		return err
	}
	if err := t.protect(ctx); err != nil {
		return err
	}
	if held, err := t.hold(ctx); held || err != nil {
		return err
	}
	switch t.state.Phase {
	case PhasePreparing:
		return t.prepare(ctx)
	case PhaseProgressing:
		return t.progress(ctx)
	case PhasePromoting:
		return t.promote(ctx)
	case PhaseSwitching:
		return t.switchTraffic(ctx)
	case PhaseRollingBack:
		return t.finishRollback(ctx)
	default:
		return t.idle(ctx)
	}
}

// enforce re-applies labels, the traffic split, and replicas on every tick, which
// covers new pods, external edits, and work a restart interrupted.
func (t *tick) enforce(ctx context.Context) error {
	if t.state.Phase == PhaseRollingBack {
		err := t.applyShare(ctx)
		if t.rollbackOverdue() {
			err = nil
		}
		return errors.Join(err, t.labelPods(ctx), t.applyReplicas(ctx))
	}
	// A promoted canary must be labeled stable before its canary share is
	// removed, or its traffic would return to the previous version.
	if err := t.labelPods(ctx); err != nil {
		return err
	}
	if err := t.applyShare(ctx); err != nil {
		return err
	}
	if t.state.Phase.abortable() {
		return t.applyReplicas(ctx)
	}
	return nil
}

func (t *tick) applyShare(ctx context.Context) error {
	if t.state.Split == SplitPods {
		if err := t.Router.SplitByPods(ctx); err != nil {
			return fmt.Errorf("split traffic by pods: %w", err)
		}
		return nil
	}
	share := t.state.layout().share()
	if err := t.Router.SetShare(ctx, share); err != nil {
		return fmt.Errorf("set canary share to %s: %w", formatShare(share), err)
	}
	return nil
}

func (t *tick) applyReplicas(ctx context.Context) error {
	if err := t.Workload.Scale(ctx, t.state.Stable.Deployment, t.state.StableReplicas); err != nil {
		return fmt.Errorf("scale stable: %w", err)
	}
	if err := t.Workload.Scale(ctx, t.state.Canary.Deployment, t.state.CanaryReplicas); err != nil {
		return fmt.Errorf("scale canary: %w", err)
	}
	return nil
}

func (t *tick) protect(ctx context.Context) error {
	protected := map[string]Protection{}
	for name := range t.snapshot.Deployments {
		protection := t.protectionOf(name)
		protected[name] = protection
		if last, marked := t.state.Protected[name]; marked && last == protection {
			continue
		}
		if err := t.Workload.Protect(ctx, name, protection); err != nil {
			return fmt.Errorf("protect Deployment %s: %w", name, err)
		}
	}
	t.state.Protected = protected
	return nil
}

func (t *tick) protectionOf(deployment string) Protection {
	if t.state.Stable.is(deployment) {
		return Protection{Deletion: true, TemplateChange: true}
	}
	involved := t.state.Canary.is(deployment) || t.state.Previous.is(deployment)
	return Protection{TemplateChange: involved && t.state.Phase.Active()}
}

func (t *tick) labelPods(ctx context.Context) error {
	for _, class := range []Class{ClassStable, ClassCanary, ClassOld, ClassPending} {
		for name, deployment := range t.snapshot.Deployments {
			if t.classOf(name) != class {
				continue
			}
			if err := t.labelAll(ctx, deployment.Pods, class); err != nil {
				return err
			}
		}
	}
	return t.labelAll(ctx, t.snapshot.Orphans, ClassPending)
}

func (t *tick) labelAll(ctx context.Context, pods []Pod, class Class) error {
	if class == ClassPending {
		t.out.UnlabeledPods += len(pods)
	}
	for i, pod := range pods {
		if pod.Class == class {
			continue
		}
		if err := t.Workload.Label(ctx, pod.Name, class); err != nil {
			return fmt.Errorf("label pod %s %s: %w", pod.Name, class, err)
		}
		pods[i].Class = class
	}
	return nil
}

func (t *tick) classOf(deployment string) Class {
	switch {
	case t.state.Stable.is(deployment):
		return ClassStable
	case t.state.Previous.is(deployment):
		return ClassOld
	case t.state.Canary.is(deployment) && t.state.Phase != PhasePreparing:
		return ClassCanary
	case slices.ContainsFunc(t.state.History, func(r Revision) bool { return r.Deployment == deployment }):
		return ClassOld
	default:
		return ClassPending
	}
}

func (t *tick) adoptStable() {
	var running, labeled []Deployment
	for _, deployment := range t.snapshot.Deployments {
		if deployment.Name == t.spec.CanaryDeployment || deployment.Replicas == 0 {
			continue
		}
		running = append(running, deployment)
		if slices.ContainsFunc(deployment.Pods, func(p Pod) bool { return p.Class == ClassStable }) {
			labeled = append(labeled, deployment)
		}
	}
	canary, canaryExists := t.snapshot.Deployments[t.spec.CanaryDeployment]
	switch {
	case len(running) == 1:
		t.adopt(running[0])
	case len(labeled) == 1:
		t.adopt(labeled[0])
	case len(running) > 1:
		t.block("several Deployments could be stable; label the pods of one with the stable class")
	case canaryExists:
		t.adopt(canary)
	default:
		t.block(fmt.Sprintf("Deployment %s not found in the screener scope", t.spec.CanaryDeployment))
	}
}

func (t *tick) adopt(deployment Deployment) {
	if deployment.Problem != "" {
		t.block(fmt.Sprintf("Deployment %s: %s", deployment.Name, deployment.Problem))
		return
	}
	revision := deployment.revision()
	t.state.Stable = &revision
	t.resolve()
	t.state.Phase = PhaseStable
	t.decide("StableAdopted", fmt.Sprintf("Deployment %s is stable: %s", revision.Deployment, &revision))
}

func (t *tick) idle(ctx context.Context) error {
	t.out.RequeueAfter = idleInterval
	if err := t.pruneHistory(ctx); err != nil {
		return err
	}
	if !t.stable.exists() {
		t.block(fmt.Sprintf("stable Deployment %s not found in the screener scope", t.state.Stable.Deployment))
		return nil
	}
	revision := t.stable.revision()
	t.state.Stable = &revision
	if t.spec.CanaryDeployment == t.stable.Name {
		t.state.Phase = PhaseStable
		t.out.Message = fmt.Sprintf("version %s is stable", t.stable.Version)
		return nil
	}
	canary, canaryExists := t.snapshot.Deployments[t.spec.CanaryDeployment]
	switch {
	case !canaryExists:
		t.block(fmt.Sprintf("canary Deployment %s not found in the screener scope", t.spec.CanaryDeployment))
	case t.state.Rejected.matches(canary):
		t.out.Message = fmt.Sprintf("version %s was rolled back: %s", canary.Version, t.state.Reason)
	case t.state.Phase == PhaseRolledBack && t.state.Canary.matches(canary):
		t.out.Message = fmt.Sprintf("version %s was rolled back: %s; %s does not reject a version: "+
			"to retry, set deploymentRef to %s, wait for the phase %s, and set it back",
			canary.Version, t.state.Reason, t.state.RollbackCause, t.stable.Name, PhaseStable)
	case canary.Problem != "":
		t.block(fmt.Sprintf("Deployment %s: %s", canary.Name, canary.Problem))
	case t.stable.Problem != "":
		t.block(fmt.Sprintf("Deployment %s: %s", t.stable.Name, t.stable.Problem))
	case canary.Version == t.stable.Version:
		t.state.Phase = PhaseStable
		t.out.Message = fmt.Sprintf("version %s is stable; Deployment %s has the same version, so there is nothing to roll out", t.stable.Version, canary.Name)
	case t.spec.Abort:
		t.out.Message = "abort is set; clear it to start the rollout"
	default:
		t.startWithMetrics(ctx, canary)
	}
	return nil
}

func (t *tick) startWithMetrics(ctx context.Context, canary Deployment) {
	if err := t.Metrics.Check(ctx, t.stable.subject(), t.spec.signals(), t.spec.Window); err != nil {
		t.out.MetricsCheck = &MetricsCheck{Problem: err.Error()}
		t.out.Message = "the rollout waits for metrics: " + err.Error()
		return
	}
	t.out.MetricsCheck = &MetricsCheck{}
	t.start(canary)
}

func (t *tick) start(canary Deployment) {
	history := slices.DeleteFunc(t.state.History, func(r Revision) bool { return r.Deployment == canary.Name })
	revision := canary.revision()
	t.state = State{
		Phase:         PhasePreparing,
		Stable:        t.state.Stable,
		Canary:        &revision,
		History:       history,
		StepsHash:     t.spec.stepsHash(),
		StepStartedAt: t.now,

		Split:          SplitPercent,
		CanaryReplicas: min(canary.Replicas, 1),
		StableReplicas: t.stable.Replicas,

		StableInstances: t.stable.instances(),
		DisruptedAt:     t.now,
	}
	t.resolve()
	if len(t.snapshot.Router) == 0 {
		t.warn("RouterNotFound", "no Deployment with router pods mounts the EPP ConfigMap; router restarts go unnoticed until one does")
	}
	t.decide("RolloutStarted", fmt.Sprintf("rolling out %s over %s", t.state.Canary, t.state.Stable))
}

func (t *tick) prepare(ctx context.Context) error {
	acked, err := t.Router.VerifyShare(ctx, t.state.Canary.Version, 0)
	if err != nil {
		return fmt.Errorf("verify initial split: %w", err)
	}
	if !acked {
		t.waitForProgress(CauseAckTimeout, "the router to load the initial split")
		return nil
	}
	t.state.Phase = PhaseProgressing
	t.state.StepStartedAt = t.now
	t.out.RequeueAfter = immediately
	return nil
}

func (t *tick) interruption() (cause RollbackCause, message string) {
	switch {
	case t.spec.Abort:
		return CauseAborted, "abort was requested"
	case t.spec.CanaryDeployment != t.state.Canary.Deployment:
		return CauseSuperseded, fmt.Sprintf("the canary changed to %s", t.spec.CanaryDeployment)
	case !t.canary.exists():
		return CauseCanaryMissing, fmt.Sprintf("Deployment %s is gone", t.state.Canary.Deployment)
	case t.canary.Version != t.state.Canary.Version:
		return CauseSuperseded, fmt.Sprintf("the canary version changed to %s", t.canary.Version)
	default:
		return "", ""
	}
}

func (t *tick) hold(ctx context.Context) (bool, error) {
	if t.state.Phase.abortable() {
		if err := t.detectDisruption(ctx); err != nil {
			return true, err
		}
		t.detectRouterRestart()
	}
	if t.spec.Paused && t.state.Phase.abortable() {
		t.pause()
		return true, nil
	}
	if !t.state.PausedAt.IsZero() {
		t.resume()
	}
	if t.state.DisruptedAt.IsZero() {
		return false, nil
	}
	return true, t.waitForWarmStable(ctx)
}

func (t *tick) pause() {
	if t.state.PausedAt.IsZero() {
		t.state.PausedAt = t.now
		t.decide("Paused", "the rollout is paused")
	}
	t.out.Message = "paused"
	t.out.RequeueAfter = idleInterval
}

func (t *tick) resume() {
	paused := t.now.Sub(t.state.PausedAt)
	t.state.StepStartedAt = t.state.StepStartedAt.Add(paused)
	t.state.DisruptedAt = t.withoutPause(t.state.DisruptedAt)
	t.state.RouterRestartedAt = t.withoutPause(t.state.RouterRestartedAt)
	t.state.BelowStableSince = t.withoutPause(t.state.BelowStableSince)
	t.state.PausedAt = time.Time{}
	t.decide("Resumed", "the rollout continues")
}

func (t *tick) withoutPause(heldSince time.Time) time.Time {
	switch {
	case heldSince.IsZero():
		return heldSince
	case heldSince.After(t.state.PausedAt):
		return t.now
	default:
		return heldSince.Add(t.now.Sub(t.state.PausedAt))
	}
}

func (t *tick) waitForProgress(cause RollbackCause, target string) {
	if t.now.Sub(t.state.StepStartedAt) > t.spec.ProgressTimeout {
		t.rollBack(cause, fmt.Sprintf("waited %s for %s", t.spec.ProgressTimeout, target))
		return
	}
	t.wait(target)
}

func (t *tick) wait(target string) {
	t.waitUntil(t.now.Add(pollInterval), target)
}

func (t *tick) waitUntil(deadline time.Time, target string) {
	t.out.Message = "waiting for " + target
	t.out.RequeueAfter = max(immediately, deadline.Sub(t.now))
}

func (t *tick) block(message string) {
	t.out.Blocked = true
	t.out.Message = message
	t.out.RequeueAfter = idleInterval
}

func (t *tick) decide(reason, message string) {
	t.out.Events = append(t.out.Events, Event{Reason: reason, Message: message})
	t.out.Message = message
	t.out.RequeueAfter = immediately
}

func (t *tick) warn(reason, message string) {
	t.out.Events = append(t.out.Events, Event{Warning: true, Reason: reason, Message: message})
	t.out.Message = message
}
