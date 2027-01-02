package controller

import (
	"context"
	"errors"
	"reflect"
	"strings"
	"testing"
	"time"

	promv1 "github.com/prometheus/client_golang/api/prometheus/v1"
	"github.com/prometheus/common/model"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/meta"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/types"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	"k8s.io/client-go/tools/events"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	"llm-d-rollout/api/v1alpha1"
	"llm-d-rollout/internal/adapter/prom"
	"llm-d-rollout/internal/rollout"
	"llm-d-rollout/internal/rollout/layout"
)

var key = types.NamespacedName{Namespace: "ns", Name: "sim"}

const eppConfig = `plugins:
  - type: disaggregatedset-rollout-screener
    parameters:
      scope:
        labelSelector: app=sim
      revisionGating:
        mode: max-role
        requiredRoles: [worker]
        revisionLabelKey: revision
`

// routerMetrics reports the new version as the only one with traffic.
type routerMetrics struct{}

func (routerMetrics) Query(_ context.Context, query string, _ time.Time, _ ...promv1.Option) (model.Value, promv1.Warnings, error) {
	if strings.HasPrefix(query, "llm_d_epp_disaggregatedset_revision_gating_share") {
		return model.Vector{
			{Metric: model.Metric{"pod": "epp", "revision": "1"}, Value: 0},
			{Metric: model.Metric{"pod": "epp", "revision": "2"}, Value: 1},
		}, nil, nil
	}
	return model.Vector{}, nil, nil
}

func deployment(version string, replicas int32) *appsv1.Deployment {
	labels := map[string]string{"app": "sim", "revision": version, "track": "pending"}
	return &appsv1.Deployment{
		ObjectMeta: metav1.ObjectMeta{Namespace: "ns", Name: "v" + version},
		Spec: appsv1.DeploymentSpec{
			Replicas: &replicas,
			Selector: &metav1.LabelSelector{MatchLabels: map[string]string{"app": "sim", "revision": version}},
			Template: corev1.PodTemplateSpec{ObjectMeta: metav1.ObjectMeta{Labels: labels}},
		},
	}
}

func pod(version, track string) *corev1.Pod {
	return &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Namespace: "ns", Name: "v" + version + "-0", Labels: map[string]string{"app": "sim", "revision": version, "track": track}},
		Status:     corev1.PodStatus{Conditions: []corev1.PodCondition{{Type: corev1.PodReady, Status: corev1.ConditionTrue}}},
	}
}

func promotingCanary() *v1alpha1.InferenceCanary {
	percent := int32(50)
	return &v1alpha1.InferenceCanary{
		ObjectMeta: metav1.ObjectMeta{Namespace: key.Namespace, Name: key.Name},
		Spec: v1alpha1.InferenceCanarySpec{
			EPP:             v1alpha1.EPPReference{ConfigMap: v1alpha1.ConfigMapKey{Name: "epp", Key: "config"}},
			VersionLabel:    "revision",
			Metrics:         v1alpha1.Metrics{Profile: "engine"},
			ClassLabel:      v1alpha1.ClassLabel{Key: "track", Stable: "stable", Canary: "canary", Old: "old", Pending: "pending"},
			Canary:          v1alpha1.CanaryReference{DeploymentRef: v1alpha1.DeploymentReference{Name: "v2"}},
			StableReplicas:  1,
			Steps:           []v1alpha1.Step{{SetWeight: &percent}},
			Analysis:        v1alpha1.Analysis{Window: metav1.Duration{Duration: time.Minute}},
			ProgressTimeout: metav1.Duration{Duration: time.Hour},
			Replacement: v1alpha1.Replacement{
				MaxSurge: new(int32(1)), WarmUpTimeout: metav1.Duration{Duration: time.Hour},
				HealthCheck: v1alpha1.Sampling{Count: 1, Timeout: metav1.Duration{Duration: time.Hour}},
			},
			StableDisruption: v1alpha1.StableDisruption{Timeout: metav1.Duration{Duration: time.Hour}},
		},
		Status: v1alpha1.InferenceCanaryStatus{
			Phase:           string(rollout.PhasePromoting),
			Stable:          &v1alpha1.RevisionStatus{Deployment: "v1", Version: "1"},
			Canary:          &v1alpha1.RevisionStatus{Deployment: "v2", Version: "2"},
			AppliedPercent:  100,
			TrafficSplit:    string(layout.SplitPods),
			CanaryReplicas:  1,
			StableInstances: []v1alpha1.PodInstance{{Name: "v1-0"}},
			StepStartedAt:   &metav1.Time{Time: time.Now()},
		},
	}
}

// Every reconcile uses a new Reconciler, as if the controller restarted
// between any two ticks of the promotion.
func TestPromotionSurvivesRestarts(t *testing.T) {
	ctx := context.Background()
	kube := newClient(t, promotingCanary(), deployment("1", 0), deployment("2", 1), pod("2", "canary"),
		&corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Namespace: "ns", Name: "epp"}, Data: map[string]string{"config": eppConfig}})
	for range 6 {
		reconciler := newReconciler(t, kube)
		if _, err := reconciler.Reconcile(ctx, ctrl.Request{NamespacedName: key}); err != nil {
			t.Fatal(err)
		}
	}

	canary := get(t, kube, key.Name, &v1alpha1.InferenceCanary{})
	if canary.Status.Phase != string(rollout.PhaseStable) || canary.Status.Stable.Version != "2" {
		t.Errorf("status = %+v, want version 2 stable", canary.Status)
	}
	if replicas := *get(t, kube, "v1", &appsv1.Deployment{}).Spec.Replicas; replicas != 0 {
		t.Errorf("old replicas = %d, want 0", replicas)
	}
	if track := get(t, kube, "v2-0", &corev1.Pod{}).Labels["track"]; track != "stable" {
		t.Errorf("new pod track = %s, want stable", track)
	}
}

func TestMismatchedVersionLabelDegrades(t *testing.T) {
	canary := promotingCanary()
	canary.Spec.VersionLabel = "other"
	kube := newClient(t, canary, &corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Namespace: "ns", Name: "epp"}, Data: map[string]string{"config": eppConfig}})
	if _, err := newReconciler(t, kube).Reconcile(context.Background(), ctrl.Request{NamespacedName: key}); err == nil {
		t.Error("Reconcile() succeeded")
	}
	status := get(t, kube, key.Name, &v1alpha1.InferenceCanary{}).Status
	if !meta.IsStatusConditionTrue(status.Conditions, conditionDegraded) || status.Phase != string(rollout.PhasePromoting) {
		t.Errorf("status = %+v, want Degraded with an unchanged phase", status)
	}
}

func TestProgressingReasonExplainsTheRollback(t *testing.T) {
	tests := map[string]struct {
		state rollout.State
		want  string
	}{
		"rolled_back":           {rollout.State{Phase: rollout.PhaseRolledBack, RollbackCause: rollout.CauseAnalysisFailed}, "AnalysisFailed"},
		"cause_not_recorded":    {rollout.State{Phase: rollout.PhaseRolledBack}, "RolledBack"},
		"stable_since_rollback": {rollout.State{Phase: rollout.PhaseStable, RollbackCause: rollout.CauseAnalysisFailed}, "Stable"},
	}
	for name, test := range tests {
		t.Run(name, func(t *testing.T) {
			canary := &v1alpha1.InferenceCanary{}
			setConditions(canary, rollout.Outcome{State: test.state}, nil)
			progressing := meta.FindStatusCondition(canary.Status.Conditions, conditionProgressing)
			if progressing.Status != metav1.ConditionFalse || progressing.Reason != test.want {
				t.Errorf("Progressing = %s with reason %s, want False with %s", progressing.Status, progressing.Reason, test.want)
			}
		})
	}
}

func TestPausedReasonExplainsTheHold(t *testing.T) {
	at := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	tests := map[string]struct {
		outcome rollout.Outcome
		want    string
	}{
		"requested":        {rollout.Outcome{State: rollout.State{PausedAt: at, Holds: rollout.Holds{DisruptedAt: at, BelowStableSince: at}}}, "Requested"},
		"stable_disrupted": {rollout.Outcome{State: rollout.State{Holds: rollout.Holds{DisruptedAt: at, BelowStableSince: at}}}, "StableDisrupted"},
		"router_restarted": {rollout.Outcome{State: rollout.State{Holds: rollout.Holds{BelowStableSince: at}, Inconclusive: 1}, RouterCold: true}, "RouterRestarted"},
		"low_hit_rate":     {rollout.Outcome{State: rollout.State{Holds: rollout.Holds{BelowStableSince: at}}}, "CanaryBelowStableHitRate"},
		"little_traffic":   {rollout.Outcome{State: rollout.State{Inconclusive: 1}}, "InsufficientData"},
	}
	for name, test := range tests {
		t.Run(name, func(t *testing.T) {
			canary := &v1alpha1.InferenceCanary{}
			test.outcome.State.Phase = rollout.PhaseProgressing
			setConditions(canary, test.outcome, nil)
			paused := meta.FindStatusCondition(canary.Status.Conditions, conditionPaused)
			if paused.Status != metav1.ConditionTrue || paused.Reason != test.want {
				t.Errorf("Paused = %s with reason %s, want True with %s", paused.Status, paused.Reason, test.want)
			}
		})
	}
}

func TestFailedTickKeepsThePausedReason(t *testing.T) {
	canary := &v1alpha1.InferenceCanary{}
	state := rollout.State{Phase: rollout.PhaseProgressing}
	setConditions(canary, rollout.Outcome{State: state, RouterCold: true}, nil)
	setConditions(canary, rollout.Outcome{State: state}, errors.New("prometheus is down"))
	paused := meta.FindStatusCondition(canary.Status.Conditions, conditionPaused)
	if paused.Status != metav1.ConditionTrue || paused.Reason != "RouterRestarted" {
		t.Errorf("Paused = %s with reason %s, want True with RouterRestarted", paused.Status, paused.Reason)
	}
	if !meta.IsStatusConditionTrue(canary.Status.Conditions, conditionDegraded) {
		t.Error("the error is not reported as Degraded")
	}
}

func TestMetricsReadyTellsTheLastCheck(t *testing.T) {
	failed, passed := &rollout.MetricsCheck{Problem: "no data for hitRate"}, &rollout.MetricsCheck{}
	ticks := []struct {
		name    string
		phase   rollout.Phase
		check   *rollout.MetricsCheck
		tickErr error
		want    metav1.ConditionStatus
	}{
		{"signal_missing", rollout.PhaseStable, failed, nil, metav1.ConditionFalse},
		{"failed_tick", rollout.PhaseStable, nil, errors.New("prometheus is down"), metav1.ConditionFalse},
		{"rollout_starts", rollout.PhasePreparing, passed, nil, metav1.ConditionTrue},
		{"rollout_goes_on", rollout.PhaseProgressing, nil, nil, metav1.ConditionTrue},
		{"nothing_to_roll_out", rollout.PhaseStable, nil, nil, ""},
	}
	canary := &v1alpha1.InferenceCanary{}
	for _, tick := range ticks {
		setConditions(canary, rollout.Outcome{State: rollout.State{Phase: tick.phase}, MetricsCheck: tick.check}, tick.tickErr)
		var got metav1.ConditionStatus
		if condition := meta.FindStatusCondition(canary.Status.Conditions, conditionMetricsReady); condition != nil {
			got = condition.Status
		}
		if got != tick.want {
			t.Errorf("%s: MetricsReady = %q, want %q", tick.name, got, tick.want)
		}
	}
}

func TestHitRateGatesFollowTheProfile(t *testing.T) {
	tests := map[string]rollout.MetricsProfile{
		"On":  {Known: true, HitRate: true},
		"Off": {Known: true},
		"":    {},
	}
	for want, profile := range tests {
		if got := hitRateGates(profile); got != want {
			t.Errorf("hitRateGates(%+v) = %q, want %q", profile, got, want)
		}
	}
}

func TestLongEventsAreCut(t *testing.T) {
	recorder := events.NewFakeRecorder(1)
	message := strings.Repeat("x", maxEventNote+1)
	(&Reconciler{Recorder: recorder}).announce(&v1alpha1.InferenceCanary{}, rollout.Outcome{Events: []rollout.Event{{Reason: "Long", Message: message}}})
	if got := strings.Count(<-recorder.Events, "x"); got != maxEventNote {
		t.Errorf("event note has %d characters, want %d", got, maxEventNote)
	}
}

func TestStatusRoundTripKeepsState(t *testing.T) {
	at := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	share := 0.125
	want := rollout.State{
		Phase: rollout.PhaseProgressing, Stable: &rollout.Revision{Deployment: "a", Version: "1", SourceCommit: "c", ImageTag: "t"},
		Canary: &rollout.Revision{Deployment: "b", Version: "2"}, Previous: &rollout.Revision{Deployment: "c", Version: "3"},
		Rejected: &rollout.Revision{Deployment: "d", Version: "4"}, History: []rollout.Revision{{Deployment: "e", Version: "5"}},
		Step: 1, StepsHash: "h", StepStartedAt: at, AppliedPercent: 10,
		Split: layout.SplitPods, CanaryReplicas: 1, StableReplicas: 9, Replacement: rollout.ReplacementChecking, AckedAt: at, WarmedAt: at, PausedAt: at,
		LastSampleAt: at, Samples: 3, Failures: 2, Inconclusive: 1, ObservedShare: &share,
		RollbackCause: rollout.CauseAborted, Reason: "r", RollbackUnacknowledged: true,
		StableInstances: []rollout.Instance{{Name: "p", UID: "u", Restarts: 1}}, StableSince: at,
		StableHitRate:   new(0.57),
		Holds:           rollout.Holds{DisruptedAt: at, BelowStableSince: at, RouterRestartedAt: at},
		RouterInstances: []rollout.Instance{{Name: "r", UID: "v", Restarts: 2}},
		Protected:       map[string]rollout.Protection{"a": {Deletion: true, TemplateChange: true}},
	}
	for _, value := range []reflect.Value{reflect.ValueOf(want), reflect.ValueOf(want.Holds)} {
		for i := range value.NumField() {
			if value.Field(i).IsZero() {
				t.Fatalf("set %s in this test", value.Type().Field(i).Name)
			}
		}
	}
	var status v1alpha1.InferenceCanaryStatus
	applyState(want, &status)
	if got := toState(status); !reflect.DeepEqual(got, want) {
		t.Errorf("round trip:\n got %+v\nwant %+v", got, want)
	}
}

func newClient(t *testing.T, objects ...client.Object) client.Client {
	t.Helper()
	scheme := runtime.NewScheme()
	if err := clientgoscheme.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	if err := v1alpha1.AddToScheme(scheme); err != nil {
		t.Fatal(err)
	}
	return fake.NewClientBuilder().WithScheme(scheme).WithObjects(objects...).
		WithStatusSubresource(&v1alpha1.InferenceCanary{}).Build()
}

func newReconciler(t *testing.T, kube client.Client) *Reconciler {
	t.Helper()
	return &Reconciler{
		Client: kube, Uncached: kube, Recorder: events.NewFakeRecorder(100), Now: time.Now,
		Prometheus: prom.Client{API: routerMetrics{}, Now: time.Now}, Profiles: parseTestProfiles(t), Presets: parseTestPresets(t),
	}
}

func get[T client.Object](t *testing.T, kube client.Client, name string, object T) T {
	t.Helper()
	if err := kube.Get(context.Background(), types.NamespacedName{Namespace: "ns", Name: name}, object); err != nil {
		t.Fatal(err)
	}
	return object
}
