// Package profiles tests the metrics profiles of the chart.
package profiles

import (
	"context"
	"encoding/json"
	"flag"
	"maps"
	"os"
	"reflect"
	"slices"
	"testing"
	"time"

	promapi "github.com/prometheus/client_golang/api"
	promv1 "github.com/prometheus/client_golang/api/prometheus/v1"
	"github.com/prometheus/common/model"
	"go.yaml.in/yaml/v3"

	"llm-d-rollout/internal/adapter/prom"
	"llm-d-rollout/internal/rollout"
	"llm-d-rollout/test/internal/testkube"
	"llm-d-rollout/test/internal/testprom"
)

const (
	namespace = "inference"
	window    = time.Minute
)

var (
	update = flag.Bool("update", false, "Rewrite the golden files.")

	stable = rollout.Subject{Version: "1", Pods: []string{"model-v1.0-a", "model-v1.0-b"}}
	canary = rollout.Subject{Version: "2", Pods: []string{"model-v2.0-a"}}
)

type fixtures struct {
	Router map[string]float64
	// Stable and Canary map each signal to its value.
	Stable map[string]float64
	Canary map[string]float64
}

func TestProfilesRender(t *testing.T) {
	for name, profile := range chartProfiles(t) {
		t.Run(name, func(t *testing.T) {
			got := render(t, profile, stable)
			golden := goldenFile(name)
			if *update {
				content, err := yaml.Marshal(got)
				if err != nil {
					t.Fatal(err)
				}
				if err := os.WriteFile(golden, content, 0o644); err != nil {
					t.Fatal(err)
				}
			}
			if want := load[map[string]string](t, golden); !reflect.DeepEqual(got, want) {
				t.Errorf("rendered queries differ from %s; if that is intended, run the test with -update\n got %q\nwant %q", golden, got, want)
			}
		})
	}
}

func TestProfilesReadTheSameSignals(t *testing.T) {
	data := load[fixtures](t, "testdata/fixtures.yaml")
	for name, profile := range chartProfiles(t) {
		t.Run(name, func(t *testing.T) {
			answers := maps.Clone(data.Router)
			for signal, query := range render(t, profile, stable) {
				answers[query] = data.Stable[signal]
			}
			for signal, query := range render(t, profile, canary) {
				answers[query] = data.Canary[signal]
			}
			analysis := newAnalysis(t, profile, answers)

			if err := analysis.Check(t.Context(), stable, window); err != nil {
				t.Errorf("Check() = %v", err)
			}
			got, err := analysis.Compare(t.Context(), stable, canary, window)
			if err != nil {
				t.Fatal(err)
			}
			want := rollout.Comparison{
				Stable: rollout.Stats{Requests: 900, HitRate: new(0.9), ITL: new(0.02), TTFT: new(0.1), TTFTP95: new(0.4), TTFTP99: new(0.8)},
				Canary: rollout.Stats{Requests: 100, ErrorRate: 0.25, HitRate: new(0.85), ITL: new(0.03), TTFT: new(0.2), TTFTP95: new(0.5), TTFTP99: new(1.5)},
				Drawn:  1000, ObservedShare: 0.1,
			}
			if !reflect.DeepEqual(got, want) {
				t.Errorf("Compare():\n got %s\nwant %s", describe(t, got), describe(t, want))
			}
		})
	}
}

func TestValuesOverrideSingleSignals(t *testing.T) {
	shipped := render(t, chartProfiles(t)["vllm"], stable)
	profile := chartProfiles(t, "--set-string=metricsProfiles.vllm.itlP95=custom", "--set=metricsProfiles.vllm.hitRate=null")["vllm"]
	want := maps.Clone(shipped)
	want[prom.ITLP95] = "custom"
	delete(want, prom.HitRate)
	if got := render(t, profile, stable); !reflect.DeepEqual(got, want) {
		t.Errorf("queries = %q, want %q", got, want)
	}
}

func chartProfiles(t *testing.T, arguments ...string) prom.Profiles {
	t.Helper()
	profiles, err := prom.ParseProfiles(testkube.MetricsProfiles(t, arguments...))
	if err != nil {
		t.Fatal(err)
	}
	if names := slices.Sorted(maps.Keys(profiles)); !slices.Equal(names, []string{"sglang", "vllm"}) {
		t.Fatalf("the chart has the profiles %v", names)
	}
	return profiles
}

func render(t *testing.T, profile prom.Profile, subject rollout.Subject) map[string]string {
	t.Helper()
	queries := map[string]string{}
	for signal := range profile {
		query, err := profile.Render(signal, namespace, subject.Pods, window)
		if err != nil {
			t.Fatal(err)
		}
		queries[signal] = query
	}
	return queries
}

func goldenFile(profile string) string {
	return "testdata/" + profile + ".golden.yaml"
}

func load[T any](t *testing.T, path string) T {
	t.Helper()
	content, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	var value T
	if err := yaml.Unmarshal(content, &value); err != nil {
		t.Fatal(err)
	}
	return value
}

// newAnalysis reads from a fake Prometheus that has no data for other queries.
func newAnalysis(t *testing.T, profile prom.Profile, answers map[string]float64) prom.Analysis {
	t.Helper()
	server := testprom.NewServer(func(_ context.Context, query string) (model.Vector, error) {
		if value, found := answers[query]; found {
			return testprom.Number(value), nil
		}
		return model.Vector{}, nil
	})
	t.Cleanup(server.Close)
	client, err := promapi.NewClient(promapi.Config{Address: server.URL})
	if err != nil {
		t.Fatal(err)
	}
	return prom.Analysis{
		Client:    prom.Client{API: promv1.NewAPI(client), Now: time.Now},
		Namespace: namespace, Screener: "screener", Profile: profile,
	}
}

func describe(t *testing.T, value any) string {
	t.Helper()
	content, err := json.Marshal(value)
	if err != nil {
		t.Fatal(err)
	}
	return string(content)
}
