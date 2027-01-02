package workload

import (
	"context"
	"slices"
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
	evicted := pod("evicted", "1", "stable")
	evicted.Status.Phase = corev1.PodFailed
	d := adapter(deployment("v1", "1", nil), deployment("v2", "2", nil),
		pod("a", "1", "stable"), pod("b", "2", "pending"), pod("c", "3", ""), evicted)
	snapshot, err := d.Snapshot(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	want := rollout.Pod{Instance: rollout.Instance{Name: "a"}, Class: rollout.ClassStable, Ready: true}
	if pods := snapshot.Deployments["v1"].Pods; len(pods) != 1 || pods[0] != want {
		t.Errorf("v1 pods = %+v", pods)
	}
	if pods := snapshot.Deployments["v2"].Pods; len(pods) != 1 || pods[0].Class != rollout.ClassPending {
		t.Errorf("v2 pods = %+v", pods)
	}
	if len(snapshot.Orphans) != 1 || snapshot.Orphans[0].Class != rollout.ClassNone {
		t.Errorf("orphans = %+v", snapshot.Orphans)
	}
}

func TestSnapshotReadsTheSourceOfAVersion(t *testing.T) {
	d := adapter(deployment("v1", "1", func(d *appsv1.Deployment) {
		d.Annotations = map[string]string{"rollout.llm-d.ai/source-commit": "abc", "rollout.llm-d.ai/image-tag": "v1.2"}
	}))
	snapshot, err := d.Snapshot(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if got := snapshot.Deployments["v1"]; got.SourceCommit != "abc" || got.ImageTag != "v1.2" {
		t.Errorf("commit %q and image tag %q, want abc and v1.2", got.SourceCommit, got.ImageTag)
	}
}

func TestInstanceCountsRestartsOfTheMainContainer(t *testing.T) {
	tests := map[string]struct {
		change func(*corev1.Pod)
		want   int32
	}{
		"first_container":   {func(*corev1.Pod) {}, 1},
		"default_container": {func(p *corev1.Pod) { p.Annotations = map[string]string{defaultContainerAnnotation: "second"} }, 2},
		"no_status_yet":     {func(p *corev1.Pod) { p.Status.ContainerStatuses = nil }, 0},
	}
	for name, test := range tests {
		t.Run(name, func(t *testing.T) {
			p := pod("a", "1", "stable")
			p.UID = "uid"
			p.Spec.Containers = []corev1.Container{{Name: "first"}, {Name: "second"}}
			p.Status.ContainerStatuses = []corev1.ContainerStatus{{Name: "second", RestartCount: 2}, {Name: "first", RestartCount: 1}}
			test.change(p)
			if got, want := instance(p, mainContainer(p)), (rollout.Instance{Name: "a", UID: "uid", Restarts: test.want}); got != want {
				t.Errorf("instance() = %+v, want %+v", got, want)
			}
		})
	}
}

func TestSnapshotFindsTheRouterByItsConfig(t *testing.T) {
	volumes := map[string]corev1.VolumeSource{
		"mounted": {ConfigMap: &corev1.ConfigMapVolumeSource{LocalObjectReference: corev1.LocalObjectReference{Name: "epp-config"}}},
		"projected": {Projected: &corev1.ProjectedVolumeSource{Sources: []corev1.VolumeProjection{
			{ConfigMap: &corev1.ConfigMapProjection{LocalObjectReference: corev1.LocalObjectReference{Name: "epp-config"}}},
		}}},
	}
	for name, volume := range volumes {
		t.Run(name, func(t *testing.T) {
			routerLabels := map[string]string{"app": "router"}
			routerDeployment := deployment("router", "", func(d *appsv1.Deployment) {
				d.Spec.Selector.MatchLabels = routerLabels
				d.Spec.Template.Labels = routerLabels
				d.Spec.Template.Spec = corev1.PodSpec{
					Volumes: []corev1.Volume{{Name: "other"}, {Name: "config", VolumeSource: volume}},
					Containers: []corev1.Container{
						{Name: "envoy", VolumeMounts: []corev1.VolumeMount{{Name: "other"}}},
						{Name: "epp", VolumeMounts: []corev1.VolumeMount{{Name: "config"}}},
					},
				}
			})
			router := pod("router", "", "")
			router.Labels = routerLabels
			unrelated := pod("unrelated", "", "")
			unrelated.Labels = map[string]string{"app": "database"}
			router.Status.ContainerStatuses = []corev1.ContainerStatus{{Name: "envoy", RestartCount: 5}, {Name: "epp", RestartCount: 1}}
			d := adapter(routerDeployment, router, unrelated, pod("a", "1", "stable"))
			d.RouterConfigMap = "epp-config"
			snapshot, err := d.Snapshot(context.Background())
			if err != nil {
				t.Fatal(err)
			}
			want := []rollout.Pod{{Instance: rollout.Instance{Name: "router", Restarts: 1}, Ready: true}}
			if !slices.Equal(snapshot.Router, want) {
				t.Errorf("router = %+v, want %+v", snapshot.Router, want)
			}
			if len(snapshot.Orphans) != 1 {
				t.Errorf("orphans = %+v, want only pod a", snapshot.Orphans)
			}
			if len(snapshot.Deployments) != 0 {
				t.Errorf("deployments = %+v, want none in the scope", snapshot.Deployments)
			}
		})
	}
}

func TestProtectMarksTheDeployment(t *testing.T) {
	ctx := context.Background()
	d := adapter(deployment("v1", "1", nil))
	steps := []struct {
		protection rollout.Protection
		want       string
	}{
		{rollout.Protection{Deletion: true}, "deletion"},
		{rollout.Protection{Deletion: true, TemplateChange: true}, "deletion,template"},
		{rollout.Protection{TemplateChange: true}, "template"},
		{rollout.Protection{}, ""},
	}
	for _, step := range steps {
		if err := d.Protect(ctx, "v1", step.protection); err != nil {
			t.Fatal(err)
		}
		marked := &appsv1.Deployment{}
		if err := d.Client.Get(ctx, client.ObjectKey{Namespace: "ns", Name: "v1"}, marked); err != nil {
			t.Fatal(err)
		}
		if got, exists := marked.Annotations[protectAnnotation]; got != step.want || exists != (step.want != "") {
			t.Errorf("%+v: annotation = %q, want %q", step.protection, got, step.want)
		}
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
	for _, err := range []error{d.Label(ctx, "gone", rollout.ClassOld), d.Scale(ctx, "gone", 0), d.Delete(ctx, "gone"), d.Protect(ctx, "gone", rollout.Protection{Deletion: true})} {
		if err != nil {
			t.Errorf("missing object: %v", err)
		}
	}
}
