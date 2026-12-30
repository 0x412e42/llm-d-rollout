package epp

import (
	"context"
	"strings"
	"testing"

	corev1 "k8s.io/api/core/v1"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/client/fake"

	"llm-d-rollout/internal/rollout"
)

const config = `# llm-d-startup-config-revision: abc
apiVersion: llm-d.ai/v1
kind: EndpointPickerConfig
plugins:
  - type: queue-scorer
  - type: disaggregatedset-rollout-screener
    parameters:
      scope:
        labelSelector: app=sim
      revisionGating:
        mode: max-role # keep
        requiredRoles: [worker]
        revisionLabelKey: revision
        trafficSplit:
          labelKey: track
          routes:
            - to: canary
              values: [team-a]
          percent:
            stable: 90
            canary: 10
            partner: 3
`

var classes = map[rollout.Class]string{
	rollout.ClassStable: "stable", rollout.ClassCanary: "canary", rollout.ClassOld: "old", rollout.ClassPending: "pending",
}

type gauges map[string]map[string]float64

func (g gauges) GatingShares(context.Context, string, string) (map[string]map[string]float64, error) {
	return g, nil
}

func newRouter(t *testing.T, content string) (*Router, client.Client) {
	t.Helper()
	name := types.NamespacedName{Namespace: "ns", Name: "epp"}
	kube := fake.NewClientBuilder().WithObjects(&corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Namespace: name.Namespace, Name: name.Name},
		Data:       map[string]string{"config.yaml": content},
	}).Build()
	return &Router{Reader: kube, Writer: kube, ConfigMap: name, Key: "config.yaml", ClassLabel: "track", ClassValues: classes}, kube
}

func read(t *testing.T, kube client.Client) *corev1.ConfigMap {
	t.Helper()
	configMap := &corev1.ConfigMap{}
	if err := kube.Get(context.Background(), types.NamespacedName{Namespace: "ns", Name: "epp"}, configMap); err != nil {
		t.Fatal(err)
	}
	return configMap
}

func TestSplitEditsOnlyTheRolloutClasses(t *testing.T) {
	tests := map[string]struct {
		split func(*Router) error
		want  string
	}{
		"whole_percent": {func(r *Router) error { return r.SetShare(context.Background(), 0.07) }, "            canary: 7\n            partner: 3\n"},
		"fraction":      {func(r *Router) error { return r.SetShare(context.Background(), 1.0/3) }, "            canary: 33.333333\n            partner: 3\n"},
		"by_pods":       {func(r *Router) error { return r.SplitByPods(context.Background()) }, "            partner: 3\n"},
	}
	for name, test := range tests {
		t.Run(name, func(t *testing.T) {
			router, kube := newRouter(t, config)
			if err := test.split(router); err != nil {
				t.Fatal(err)
			}
			head, _, _ := strings.Cut(config, "            stable: 90")
			want := head + test.want + "            old: 0\n            pending: 0\n"
			if got := read(t, kube).Data["config.yaml"]; got != want {
				t.Errorf("config:\n%s\nwant:\n%s", got, want)
			}
			before := read(t, kube).ResourceVersion
			if err := test.split(router); err != nil {
				t.Fatal(err)
			}
			if after := read(t, kube).ResourceVersion; after != before {
				t.Error("an unchanged split rewrote the ConfigMap")
			}
		})
	}
}

func TestSetShareCreatesAMissingSplit(t *testing.T) {
	head, _, _ := strings.Cut(config, "        trafficSplit:")
	router, kube := newRouter(t, head)
	if err := router.SetShare(context.Background(), 0); err != nil {
		t.Fatal(err)
	}
	doc, err := parse(read(t, kube).Data["config.yaml"], "")
	if err != nil {
		t.Fatal(err)
	}
	if doc.setSplit("track", classes, map[rollout.Class]float64{rollout.ClassCanary: 0, rollout.ClassOld: 0, rollout.ClassPending: 0}) {
		t.Errorf("split = %+v", doc.screener.split)
	}
}

func TestVerifyShare(t *testing.T) {
	router, _ := newRouter(t, config)
	if err := router.SetShare(context.Background(), 0.25); err != nil {
		t.Fatal(err)
	}
	tests := []struct {
		name    string
		gauges  gauges
		version string
		share   float64
		want    bool
	}{
		{"matches", gauges{"epp-0": {"1": 0.75, "2": 0.25}}, "2", 0.25, true},
		{"thirds", gauges{"epp-0": {"1": 2 * 33.333333 / 100, "2": 33.333333 / 100}}, "2", 1.0 / 3, true},
		{"one_pod_less_of_a_hundred", gauges{"epp-0": {"1": 0.7475, "2": 0.2525}}, "2", 0.25, false},
		{"old_share", gauges{"epp-0": {"1": 0.9, "2": 0.1}}, "2", 0.25, false},
		{"one_replica_is_behind", gauges{"epp-0": {"1": 0.75, "2": 0.25}, "epp-1": {"1": 0.9, "2": 0.1}}, "2", 0.25, false},
		{"version_without_ready_pods", gauges{"epp-0": {"1": 1}}, "2", 0, true},
		{"no_metrics", gauges{}, "2", 0, false},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			router.Gauges = test.gauges
			got, err := router.VerifyShare(context.Background(), test.version, test.share)
			if err != nil || got != test.want {
				t.Errorf("VerifyShare() = %v, %v; want %v", got, err, test.want)
			}
		})
	}
}

func TestUnsupportedConfigIsRejected(t *testing.T) {
	tests := map[string]string{
		"disaggregated":      strings.Replace(config, "[worker]", "[prefill, decode]", 1),
		"gating_disabled":    strings.Replace(config, "max-role", "disabled", 1),
		"no_screener":        strings.Replace(config, "type: disaggregatedset-rollout-screener", "type: other", 1),
		"ambiguous_screener": config + "  - type: disaggregatedset-rollout-screener\n",
	}
	for name, content := range tests {
		t.Run(name, func(t *testing.T) {
			if _, err := parse(content, ""); err == nil {
				t.Error("parse() succeeded")
			}
		})
	}
}
