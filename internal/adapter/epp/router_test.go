package epp

import (
	"context"
	"strings"
	"testing"
	"time"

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

type gauges struct {
	shares map[string]map[string]float64
	loaded map[string]time.Time
}

func (g gauges) GatingShares(context.Context, string, string) (map[string]map[string]float64, error) {
	return g.shares, nil
}

func (g gauges) ConfigLoadedAt(context.Context, string, string) (map[string]time.Time, error) {
	return g.loaded, nil
}

func newRouter(t *testing.T, content string) (*Router, client.Client) {
	t.Helper()
	name := types.NamespacedName{Namespace: "ns", Name: "epp"}
	kube := fake.NewClientBuilder().WithObjects(&corev1.ConfigMap{
		ObjectMeta: metav1.ObjectMeta{Namespace: name.Namespace, Name: name.Name},
		Data:       map[string]string{"config.yaml": content},
	}).Build()
	now := time.Date(2026, 1, 1, 0, 0, 0, 170_000_000, time.UTC)
	return &Router{
		Reader: kube, Writer: kube, ConfigMap: name, Key: "config.yaml", ClassLabel: "track", ClassValues: classes,
		Now: func() time.Time { return now },
	}, kube
}

func read(t *testing.T, kube client.Client) *corev1.ConfigMap {
	t.Helper()
	configMap := &corev1.ConfigMap{}
	if err := kube.Get(context.Background(), types.NamespacedName{Namespace: "ns", Name: "epp"}, configMap); err != nil {
		t.Fatal(err)
	}
	return configMap
}

func TestSetShareEditsOnlyTheSplit(t *testing.T) {
	router, kube := newRouter(t, config)
	if err := router.SetShare(context.Background(), 25); err != nil {
		t.Fatal(err)
	}
	want := strings.Replace(config, `            stable: 90
            canary: 10
            partner: 3
`, `            canary: 25
            partner: 3
            old: 0
            pending: 0
`, 1)
	if got := read(t, kube).Data["config.yaml"]; got != want {
		t.Errorf("config:\n%s\nwant:\n%s", got, want)
	}
}

func TestSetShareIsIdempotent(t *testing.T) {
	router, kube := newRouter(t, config)
	for range 2 {
		if err := router.SetShare(context.Background(), 25); err != nil {
			t.Fatal(err)
		}
	}
	before := read(t, kube).ResourceVersion
	if err := router.SetShare(context.Background(), 25); err != nil {
		t.Fatal(err)
	}
	if after := read(t, kube).ResourceVersion; after != before {
		t.Errorf("an unchanged share rewrote the ConfigMap")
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
	if doc.setSplit("track", classes, 0) {
		t.Errorf("split = %+v", doc.screener.split)
	}
}

func TestVerifyShare(t *testing.T) {
	router, _ := newRouter(t, config)
	if err := router.SetShare(context.Background(), 25); err != nil {
		t.Fatal(err)
	}
	before, after := router.Now().Add(-time.Second), router.Now().Add(time.Second)
	matching := map[string]map[string]float64{"epp-0": {"1": 0.75, "2": 0.25}}
	tests := []struct {
		name    string
		gauges  gauges
		version string
		percent int
		want    bool
	}{
		{"loaded", gauges{matching, map[string]time.Time{"epp-0": after}}, "2", 25, true},
		{"loaded_in_the_second_of_the_write", gauges{matching, map[string]time.Time{"epp-0": router.Now().Truncate(time.Second)}}, "2", 25, true},
		{"share_matches_by_chance", gauges{matching, map[string]time.Time{"epp-0": before}}, "2", 25, false},
		{"old_share", gauges{map[string]map[string]float64{"epp-0": {"1": 0.9, "2": 0.1}}, map[string]time.Time{"epp-0": after}}, "2", 25, false},
		{"version_without_ready_pods", gauges{map[string]map[string]float64{"epp-0": {"1": 1}}, map[string]time.Time{"epp-0": after}}, "2", 0, true},
		{"no_metrics", gauges{}, "2", 0, false},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			router.Gauges = test.gauges
			got, err := router.VerifyShare(context.Background(), test.version, test.percent)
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
