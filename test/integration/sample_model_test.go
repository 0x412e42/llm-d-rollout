package integration

import (
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"

	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/api/equality"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"llm-d-rollout/api/v1alpha1"
	"llm-d-rollout/test/internal/testkube"
)

const (
	digest       = "--set=image.digest=sha256:0000000000000000000000000000000000000000000000000000000000000000"
	anotherImage = "--set=image.digest=sha256:1111111111111111111111111111111111111111111111111111111111111111"
)

func TestRevisionOfTheSampleModel(t *testing.T) {
	t.Parallel()
	tests := map[string]struct {
		before, after []string
		changes       bool
	}{
		"digest":              {before: []string{digest}, after: []string{anotherImage}, changes: true},
		"tag_without_digest":  {after: []string{"--set=image.tag=other"}, changes: true},
		"args":                {after: []string{"--set=args={--seed=1}"}, changes: true},
		"env":                 {after: []string{"--set=env[0].name=A,env[0].value=b"}, changes: true},
		"config":              {after: []string{"--set=config.seed=1"}, changes: true},
		"salt":                {after: []string{"--set=revisionSalt=1"}, changes: true},
		"tag_with_digest":     {before: []string{digest}, after: []string{digest, "--set=image.tag=other"}},
		"commit":              {after: []string{"--set-string=sourceCommit=abc"}},
		"rollout_and_release": {after: []string{"--set=stableReplicas=7,resources=null", "--namespace=other"}},
	}
	for name, test := range tests {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			before, after := renderedRevision(t, test.before...), renderedRevision(t, test.after...)
			if changed := before != after; changed != test.changes {
				t.Errorf("revision %s became %s, want a change: %t", before, after, test.changes)
			}
		})
	}
}

var revisionLabel = regexp.MustCompile(`(?m)^ +revision: "([0-9a-f]{10})"$`)

func renderedRevision(t *testing.T, arguments ...string) string {
	t.Helper()
	manifest := testkube.Helm(t, append([]string{"template", "sample", testkube.SampleModel}, arguments...)...)
	match := revisionLabel.FindStringSubmatch(manifest)
	if match == nil {
		t.Fatalf("no quoted revision label in\n%s", manifest)
	}
	return match[1]
}

func TestMutableTagIsReportedInTheNotes(t *testing.T) {
	t.Parallel()
	for argument, warns := range map[string]bool{digest: false, "--set=image.digest=": true} {
		notes := testkube.Helm(t, "install", "sample", testkube.SampleModel, "--dry-run=client", argument)
		if got := strings.Contains(notes, "Tags are mutable"); got != warns {
			t.Errorf("%s: warning = %t, want %t", argument, got, warns)
		}
	}
}

func TestReleasesOfTheSampleModel(t *testing.T) {
	t.Parallel()
	m := newSampleModel(t)

	m.release(digest)
	first := m.canaryDeployment()
	m.AssertReplicas(map[string]int32{first: 4})
	original := testkube.Get(m.Namespace, first, &appsv1.Deployment{})

	m.release(digest, "--set-string=sourceCommit=abc", "--set=image.tag=other")
	if got := m.canaryDeployment(); got != first {
		t.Errorf("another commit and tag moved the canary from %s to %s", first, got)
	}
	deployment := testkube.Get(m.Namespace, first, &appsv1.Deployment{})
	if got := deployment.Annotations["rollout.llm-d.ai/source-commit"]; got != "abc" {
		t.Errorf("source commit = %q, want abc", got)
	}
	if !equality.Semantic.DeepEqual(deployment.Spec.Template, original.Spec.Template) {
		t.Error("another commit changed the pods")
	}

	if err := m.tryRelease(digest, "--set=resources=null"); err == nil || !strings.Contains(err.Error(), "revisionSalt") {
		t.Errorf("err = %v, want a change of deployed pods refused", err)
	}

	m.release(anotherImage, "--set=config.seed=1")
	second := m.canaryDeployment()
	m.AssertReplicas(map[string]int32{first: 4, second: 0})
	var configs corev1.ConfigMapList
	if err := admin.List(t.Context(), &configs, client.InNamespace(m.Name), client.MatchingLabels{"app.kubernetes.io/instance": "sample"}); err != nil {
		t.Fatal(err)
	}
	for _, config := range configs.Items {
		if config.Immutable == nil || !*config.Immutable {
			t.Errorf("ConfigMap %s is mutable", config.Name)
		}
	}
	if len(configs.Items) != 2 {
		t.Errorf("%d ConfigMaps, want one for each config", len(configs.Items))
	}

	m.release(digest)
	if got := m.canaryDeployment(); got != first {
		t.Errorf("the first content got Deployment %s, want %s again", got, first)
	}
	m.AssertReplicas(map[string]int32{first: 4, second: 0})
}

type sampleModel struct {
	testkube.Namespace
	kubeconfig string
}

func newSampleModel(t *testing.T) sampleModel {
	t.Helper()
	m := sampleModel{Namespace: testkube.NewNamespace(t, admin, "sample-model"), kubeconfig: filepath.Join(t.TempDir(), "kubeconfig")}
	if err := os.WriteFile(m.kubeconfig, cluster.KubeConfig, 0o600); err != nil {
		t.Fatal(err)
	}
	return m
}

func (m sampleModel) release(arguments ...string) {
	m.T.Helper()
	if err := m.tryRelease(arguments...); err != nil {
		m.T.Fatal(err)
	}
}

func (m sampleModel) tryRelease(arguments ...string) error {
	_, err := testkube.TryHelm(append([]string{"upgrade", "--install", "sample", testkube.SampleModel,
		"--namespace=" + m.Name, "--kubeconfig=" + m.kubeconfig}, arguments...)...)
	return err
}

func (m sampleModel) canaryDeployment() string {
	m.T.Helper()
	return testkube.Get(m.Namespace, "sample-model", &v1alpha1.InferenceCanary{}).Spec.Canary.DeploymentRef.Name
}
