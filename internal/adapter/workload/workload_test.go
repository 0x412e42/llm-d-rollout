package workload

import (
	"context"
	"testing"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/labels"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	"llm-d-rollout/internal/rollout"
)

func deployment(name, version string, change func(*appsv1.Deployment)) *appsv1.Deployment {
	replicas := int32(1)
	d := &appsv1.Deployment{
		ObjectMeta: metav1.ObjectMeta{Namespace: "ns", Name: name},
		Spec: appsv1.DeploymentSpec{
			Replicas: &replicas,
			Selector: &metav1.LabelSelector{MatchLabels: map[string]string{"app": "sim", "revision": version}},
			Template: corev1.PodTemplateSpec{ObjectMeta: metav1.ObjectMeta{
				Labels: map[string]string{"app": "sim", "revision": version, "track": "pending"},
			}},
		},
	}
	if change != nil {
		change(d)
	}
	return d
}

func pod(name, version, track string) *corev1.Pod {
	return &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{Namespace: "ns", Name: name, Labels: map[string]string{"app": "sim", "revision": version, "track": track}},
		Status:     corev1.PodStatus{Conditions: []corev1.PodCondition{{Type: corev1.PodReady, Status: corev1.ConditionTrue}}},
	}
}

func adapter(objects ...client.Object) Deployments {
	return Deployments{
		Client:       fake.NewClientBuilder().WithObjects(objects...).Build(),
		Namespace:    "ns",
		Scope:        labels.SelectorFromSet(labels.Set{"app": "sim"}),
		VersionLabel: "revision",
		ClassLabel:   "track",
		ClassValues: map[rollout.Class]string{
			rollout.ClassStable: "stable", rollout.ClassCanary: "canary", rollout.ClassOld: "old", rollout.ClassPending: "pending",
		},
	}
}

func TestSnapshotAssignsPodsByVersion(t *testing.T) {
	d := adapter(deployment("v1", "1", nil), deployment("v2", "2", nil),
		pod("a", "1", "stable"), pod("b", "2", "pending"), pod("c", "3", ""))
	snapshot, err := d.Snapshot(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if pods := snapshot.Deployments["v1"].Pods; len(pods) != 1 || pods[0] != (rollout.Pod{Name: "a", Class: rollout.ClassStable, Ready: true}) {
		t.Errorf("v1 pods = %+v", pods)
	}
	if pods := snapshot.Deployments["v2"].Pods; len(pods) != 1 || pods[0].Class != rollout.ClassPending {
		t.Errorf("v2 pods = %+v", pods)
	}
	if len(snapshot.Orphans) != 1 || snapshot.Orphans[0].Class != rollout.ClassNone {
		t.Errorf("orphans = %+v", snapshot.Orphans)
	}
}

func TestUnsafeTemplatesAreReported(t *testing.T) {
	tests := map[string]func(*appsv1.Deployment){
		"no_version":        func(d *appsv1.Deployment) { delete(d.Spec.Template.Labels, "revision") },
		"not_pending":       func(d *appsv1.Deployment) { d.Spec.Template.Labels["track"] = "stable" },
		"shared_selector":   func(d *appsv1.Deployment) { delete(d.Spec.Selector.MatchLabels, "revision") },
		"class_in_selector": func(d *appsv1.Deployment) { d.Spec.Selector.MatchLabels["track"] = "pending" },
	}
	for name, change := range tests {
		t.Run(name, func(t *testing.T) {
			snapshot, err := adapter(deployment("v1", "1", change)).Snapshot(context.Background())
			if err != nil {
				t.Fatal(err)
			}
			if snapshot.Deployments["v1"].Problem == "" {
				t.Error("no problem reported")
			}
		})
	}
}

func TestLabelAndScale(t *testing.T) {
	ctx := context.Background()
	d := adapter(deployment("v1", "1", nil), pod("a", "1", "pending"))
	if err := d.Label(ctx, "a", rollout.ClassStable); err != nil {
		t.Fatal(err)
	}
	if err := d.Scale(ctx, "v1", 4); err != nil {
		t.Fatal(err)
	}
	labeled, scaled := &corev1.Pod{}, &appsv1.Deployment{}
	if err := d.Client.Get(ctx, client.ObjectKey{Namespace: "ns", Name: "a"}, labeled); err != nil {
		t.Fatal(err)
	}
	if err := d.Client.Get(ctx, client.ObjectKey{Namespace: "ns", Name: "v1"}, scaled); err != nil {
		t.Fatal(err)
	}
	if labeled.Labels["track"] != "stable" || labeled.Labels["app"] != "sim" {
		t.Errorf("labels = %v", labeled.Labels)
	}
	if *scaled.Spec.Replicas != 4 {
		t.Errorf("replicas = %d, want 4", *scaled.Spec.Replicas)
	}
	for _, err := range []error{d.Label(ctx, "gone", rollout.ClassOld), d.Scale(ctx, "gone", 0), d.Delete(ctx, "gone")} {
		if err != nil {
			t.Errorf("missing object: %v", err)
		}
	}
}
