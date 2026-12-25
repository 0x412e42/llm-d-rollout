// Package testkube has helpers shared by the tests that use a Kubernetes API.
package testkube

import (
	"errors"
	"fmt"
	"io"
	"os"
	"slices"
	"strings"
	"testing"
	"time"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	eventsv1 "k8s.io/api/events/v1"
	rbacv1 "k8s.io/api/rbac/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/apis/meta/v1/unstructured"
	"k8s.io/apimachinery/pkg/runtime"
	"k8s.io/apimachinery/pkg/util/yaml"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"llm-d-rollout/api/v1alpha1"
)

func NewScheme() (*runtime.Scheme, error) {
	scheme := runtime.NewScheme()
	return scheme, errors.Join(clientgoscheme.AddToScheme(scheme), v1alpha1.AddToScheme(scheme))
}

// CanaryName is the InferenceCanary that the Namespace helpers act on.
const CanaryName = "sim"

type Namespace struct {
	T    *testing.T
	Kube client.Client
	Name string
}

func NewNamespace(t *testing.T, kube client.Client, name string) Namespace {
	t.Helper()
	if err := kube.Create(t.Context(), &corev1.Namespace{ObjectMeta: metav1.ObjectMeta{Name: name}}); err != nil {
		t.Fatal(err)
	}
	return Namespace{T: t, Kube: kube, Name: name}
}

func (n Namespace) Create(object client.Object) {
	n.T.Helper()
	object.SetNamespace(n.Name)
	if err := n.Kube.Create(n.T.Context(), object); err != nil {
		n.T.Fatal(err)
	}
}

// CreateFromFile replaces each old string with the new one that follows it.
func (n Namespace) CreateFromFile(path string, oldnew ...string) {
	n.T.Helper()
	content, err := os.ReadFile(path)
	if err != nil {
		n.T.Fatal(err)
	}
	decoder := yaml.NewYAMLOrJSONDecoder(strings.NewReader(strings.NewReplacer(oldnew...).Replace(string(content))), 4096)
	for {
		object := &unstructured.Unstructured{}
		if err := decoder.Decode(object); errors.Is(err, io.EOF) {
			return
		} else if err != nil {
			n.T.Fatalf("decode %s: %v", path, err)
		}
		if len(object.Object) == 0 {
			continue
		}
		n.place(object)
		if err := n.Kube.Create(n.T.Context(), object); err != nil {
			n.T.Fatalf("create %s %s from %s: %v", object.GetKind(), object.GetName(), path, err)
		}
	}
}

func (n Namespace) place(object *unstructured.Unstructured) {
	n.T.Helper()
	namespaced, err := n.Kube.IsObjectNamespaced(object)
	if err != nil {
		n.T.Fatal(err)
	}
	if namespaced && object.GetNamespace() == "" {
		object.SetNamespace(n.Name)
	}
	subjects, found, err := unstructured.NestedSlice(object.Object, "subjects")
	if err != nil {
		n.T.Fatal(err)
	}
	if !found {
		return
	}
	for _, subject := range subjects {
		fields := subject.(map[string]any)
		if fields["kind"] == rbacv1.ServiceAccountKind && fields["namespace"] == nil {
			fields["namespace"] = n.Name
		}
	}
	if err := unstructured.SetNestedSlice(object.Object, subjects, "subjects"); err != nil {
		n.T.Fatal(err)
	}
}

func (n Namespace) StartRollout(deployment string) {
	n.T.Helper()
	canary := Get(n, CanaryName, &v1alpha1.InferenceCanary{})
	original := canary.DeepCopy()
	canary.Spec.Canary.DeploymentRef.Name = deployment
	if err := n.Kube.Patch(n.T.Context(), canary, client.MergeFrom(original)); err != nil {
		n.T.Fatal(err)
	}
}

func (n Namespace) WaitForPhase(timeout time.Duration, phases ...string) {
	n.T.Helper()
	n.WaitForStatus(timeout, func(s v1alpha1.InferenceCanaryStatus) bool { return slices.Contains(phases, s.Phase) })
}

func (n Namespace) WaitForStatus(timeout time.Duration, reached func(v1alpha1.InferenceCanaryStatus) bool) {
	n.T.Helper()
	WaitFor(n.T, timeout, func() error {
		status := Get(n, CanaryName, &v1alpha1.InferenceCanary{}).Status
		if reached(status) {
			return nil
		}
		return fmt.Errorf("phase %q, step %d: %s; conditions: %+v", status.Phase, status.CurrentStep, status.Message, status.Conditions)
	})
}

// WaitForEvent polls, because events are sent after the status is updated.
func (n Namespace) WaitForEvent(reason string) {
	n.T.Helper()
	WaitFor(n.T, 10*time.Second, func() error {
		var events eventsv1.EventList
		if err := n.Kube.List(n.T.Context(), &events, client.InNamespace(n.Name)); err != nil {
			return err
		}
		if slices.ContainsFunc(events.Items, func(e eventsv1.Event) bool { return e.Reason == reason }) {
			return nil
		}
		return fmt.Errorf("no %s event", reason)
	})
}

func (n Namespace) AssertReplicas(want map[string]int32) {
	n.T.Helper()
	for name, replicas := range want {
		if got := *Get(n, name, &appsv1.Deployment{}).Spec.Replicas; got != replicas {
			n.T.Errorf("%s has %d replicas, want %d", name, got, replicas)
		}
	}
}

func Get[T client.Object](n Namespace, name string, object T) T {
	n.T.Helper()
	if err := n.Kube.Get(n.T.Context(), client.ObjectKey{Namespace: n.Name, Name: name}, object); err != nil {
		n.T.Fatal(err)
	}
	return object
}

// WaitFor polls check until it returns nil and fails with its last error.
func WaitFor(t *testing.T, timeout time.Duration, check func() error) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for {
		err := check()
		if err == nil {
			return
		}
		if time.Now().After(deadline) {
			t.Fatalf("after %s: %v", timeout, err)
		}
		select {
		case <-t.Context().Done():
			t.Fatal(t.Context().Err())
		case <-time.After(200 * time.Millisecond):
		}
	}
}
