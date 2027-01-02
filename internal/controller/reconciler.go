// Package controller drives rollouts from InferenceCanary resources.
package controller

import (
	"context"
	"errors"
	"fmt"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"k8s.io/apimachinery/pkg/types"
	"k8s.io/client-go/tools/events"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/builder"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/handler"
	"sigs.k8s.io/controller-runtime/pkg/log"
	"sigs.k8s.io/controller-runtime/pkg/predicate"
	"sigs.k8s.io/controller-runtime/pkg/reconcile"

	"llm-d-rollout/api/v1alpha1"
	"llm-d-rollout/internal/adapter/epp"
	"llm-d-rollout/internal/adapter/prom"
	"llm-d-rollout/internal/adapter/workload"
	"llm-d-rollout/internal/rollout"
)

const (
	conditionProgressing  = "Progressing"
	conditionPaused       = "Paused"
	conditionDegraded     = "Degraded"
	conditionMetricsReady = "MetricsReady"
)

type Reconciler struct {
	Client client.Client
	// Uncached reads the ConfigMap, so no list or watch permission is needed.
	Uncached   client.Reader
	Prometheus prom.Client
	Profiles   prom.Profiles
	Presets    Presets
	Recorder   events.EventRecorder
	Now        func() time.Time
}

func (r *Reconciler) SetupWithManager(mgr ctrl.Manager) error {
	return ctrl.NewControllerManagedBy(mgr).
		For(&v1alpha1.InferenceCanary{}, builder.WithPredicates(predicate.GenerationChangedPredicate{})).
		Watches(&corev1.Pod{}, handler.EnqueueRequestsFromMapFunc(r.canariesInNamespace)).
		Watches(&appsv1.Deployment{}, handler.EnqueueRequestsFromMapFunc(r.canariesInNamespace)).
		Complete(r)
}

func (r *Reconciler) canariesInNamespace(ctx context.Context, object client.Object) []reconcile.Request {
	var canaries v1alpha1.InferenceCanaryList
	if err := r.Client.List(ctx, &canaries, client.InNamespace(object.GetNamespace())); err != nil {
		log.FromContext(ctx).Error(err, "list InferenceCanaries")
		return nil
	}
	requests := make([]reconcile.Request, 0, len(canaries.Items))
	for i := range canaries.Items {
		requests = append(requests, reconcile.Request{NamespacedName: client.ObjectKeyFromObject(&canaries.Items[i])})
	}
	return requests
}

func (r *Reconciler) Reconcile(ctx context.Context, request ctrl.Request) (ctrl.Result, error) {
	canary := &v1alpha1.InferenceCanary{}
	if err := r.Client.Get(ctx, request.NamespacedName, canary); err != nil {
		if apierrors.IsNotFound(err) {
			forgetMetrics(request.NamespacedName)
		}
		return ctrl.Result{}, client.IgnoreNotFound(err)
	}
	if !canary.DeletionTimestamp.IsZero() {
		return ctrl.Result{}, nil
	}

	metrics := canary.Spec.Metrics
	queries, problem := r.Profiles.Select(metrics.Profile, metrics.Signals)
	profile := toMetricsProfile(metrics.Profile, queries, problem)
	outcome, tickErr := r.tick(ctx, canary, queries, profile)
	if err := r.persist(ctx, canary, profile, outcome, tickErr); err != nil {
		if apierrors.IsConflict(err) {
			return ctrl.Result{RequeueAfter: time.Second}, nil
		}
		return ctrl.Result{}, fmt.Errorf("update status: %w", err)
	}
	if tickErr != nil {
		return ctrl.Result{}, tickErr
	}
	r.announce(canary, outcome)
	recordOutcome(request.NamespacedName, outcome)
	return ctrl.Result{RequeueAfter: outcome.RequeueAfter}, nil
}

func (r *Reconciler) tick(ctx context.Context, canary *v1alpha1.InferenceCanary, queries prom.Profile, profile rollout.MetricsProfile) (rollout.Outcome, error) {
	state := toState(canary.Status)
	machine, err := r.machine(ctx, canary, queries)
	if err != nil {
		return rollout.Outcome{State: state}, err
	}
	return machine.Tick(ctx, toSpec(canary.Spec, profile, r.Presets), state)
}

func (r *Reconciler) machine(ctx context.Context, canary *v1alpha1.InferenceCanary, queries prom.Profile) (rollout.Machine, error) {
	spec := canary.Spec
	classValues := toClassValues(spec.ClassLabel)
	router := &epp.Router{
		Reader:       r.Uncached,
		Writer:       r.Client,
		Gauges:       r.Prometheus,
		ConfigMap:    types.NamespacedName{Namespace: canary.Namespace, Name: spec.EPP.ConfigMap.Name},
		Key:          spec.EPP.ConfigMap.Key,
		ScreenerName: spec.EPP.ScreenerName,
		ClassLabel:   spec.ClassLabel.Key,
		ClassValues:  classValues,
	}
	screener, err := router.Screener(ctx)
	if err != nil {
		return rollout.Machine{}, err
	}
	if screener.RevisionLabel != spec.VersionLabel {
		return rollout.Machine{}, fmt.Errorf("versionLabel %q differs from the screener's revisionLabelKey %q", spec.VersionLabel, screener.RevisionLabel)
	}
	scope, err := labels.Parse(screener.Scope)
	if err != nil {
		return rollout.Machine{}, fmt.Errorf("parse screener scope: %w", err)
	}
	if scope.Empty() {
		return rollout.Machine{}, errors.New("the screener scope selects every pod")
	}
	return rollout.Machine{
		Router: router,
		Metrics: prom.Analysis{
			Client:    r.Prometheus,
			Namespace: canary.Namespace,
			Screener:  screener.Name,
			Profile:   queries,
		},
		Workload: workload.Deployments{
			Client:          r.Client,
			Namespace:       canary.Namespace,
			Scope:           scope,
			VersionLabel:    spec.VersionLabel,
			ClassLabel:      spec.ClassLabel.Key,
			ClassValues:     classValues,
			RouterConfigMap: spec.EPP.ConfigMap.Name,
		},
		Now: r.Now,
	}, nil
}

// persist relies on the resource version: a tick computed from a stale read
// fails here instead of overwriting a newer decision.
func (r *Reconciler) persist(ctx context.Context, canary *v1alpha1.InferenceCanary, profile rollout.MetricsProfile, outcome rollout.Outcome, tickErr error) error {
	before := canary.Status.DeepCopy()
	status := &canary.Status
	if tickErr == nil {
		applyState(outcome.State, status)
		status.Message = outcome.Message
		status.UnlabeledPods = int32(outcome.UnlabeledPods)
		status.HitRateGates = hitRateGates(profile)
		status.ObservedGeneration = canary.Generation
	}
	setConditions(canary, outcome, tickErr)
	if equality.Semantic.DeepEqual(before, status) {
		return nil
	}
	return r.Client.Status().Update(ctx, canary)
}

func hitRateGates(profile rollout.MetricsProfile) string {
	switch {
	case profile.Problem != "":
		return ""
	case profile.HitRate:
		return "On"
	default:
		return "Off"
	}
}

func setConditions(canary *v1alpha1.InferenceCanary, outcome rollout.Outcome, tickErr error) {
	phase, cause := outcome.State.Phase, outcome.State.RollbackCause
	reason := string(phase)
	switch {
	case phase == rollout.PhaseInitializing:
		reason = "Initializing"
	case phase != rollout.PhaseStable && cause != "":
		reason = string(cause)
	}
	set := func(kind string, status bool, reason, message string) {
		value := metav1.ConditionFalse
		if status {
			value = metav1.ConditionTrue
		}
		meta.SetStatusCondition(&canary.Status.Conditions, metav1.Condition{
			Type: kind, Status: value, Reason: reason, Message: message, ObservedGeneration: canary.Generation,
		})
	}
	set(conditionProgressing, phase.Active(), reason, canary.Status.Message)

	switch {
	case tickErr != nil:
	case !outcome.State.PausedAt.IsZero():
		set(conditionPaused, true, "Requested", "spec.paused is set")
	case !outcome.State.DisruptedAt.IsZero():
		set(conditionPaused, true, "StableDisrupted", canary.Status.Message)
	case outcome.RouterCold:
		set(conditionPaused, true, "RouterRestarted", canary.Status.Message)
	case !outcome.State.BelowStableSince.IsZero():
		set(conditionPaused, true, "CanaryBelowStableHitRate", canary.Status.Message)
	case outcome.State.Inconclusive > 0:
		set(conditionPaused, true, "InsufficientData", "the share is held until both versions get enough requests")
	default:
		set(conditionPaused, false, "Running", "")
	}

	switch check := outcome.MetricsCheck; {
	case tickErr != nil:
	case check == nil && phase == rollout.PhaseStable:
		meta.RemoveStatusCondition(&canary.Status.Conditions, conditionMetricsReady)
	case check == nil:
	case check.Problem != "":
		set(conditionMetricsReady, false, "SignalsMissing", check.Problem)
	default:
		set(conditionMetricsReady, true, "SignalsFound", "")
	}

	switch {
	case tickErr != nil:
		set(conditionDegraded, true, "ReconcileError", tickErr.Error())
	case outcome.Blocked:
		set(conditionDegraded, true, "Blocked", outcome.Message)
	default:
		set(conditionDegraded, false, "Healthy", "")
	}
}

// maxEventNote is the API server's limit; it rejects longer events.
const maxEventNote = 1024

func (r *Reconciler) announce(canary *v1alpha1.InferenceCanary, outcome rollout.Outcome) {
	for _, event := range outcome.Events {
		kind := corev1.EventTypeNormal
		if event.Warning {
			kind = corev1.EventTypeWarning
		}
		r.Recorder.Eventf(canary, nil, kind, event.Reason, "Rollout", "%s", event.Message[:min(len(event.Message), maxEventNote)])
	}
}
