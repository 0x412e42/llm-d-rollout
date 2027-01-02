package prom

import (
	"context"
	"errors"
	"maps"
	"math"
	"strings"
	"testing"
	"time"

	promv1 "github.com/prometheus/client_golang/api/prometheus/v1"
	"github.com/prometheus/common/model"

	"llm-d-rollout/internal/rollout"
	"llm-d-rollout/internal/rollout/judge"
)

const engineProfile = `
engine:
  requests: requests{pod=~"{{.Pods}}"}
  errorRate: error_rate{pod=~"{{.Pods}}"}
  hitRate: hit_rate{pod=~"{{.Pods}}"}
  ttft: ttft{pod=~"{{.Pods}}",q="{{.Quantile}}"}
  custom: custom{pod=~"{{.Pods}}"}
`

// answers maps query fragments to values; a query must match every fragment of
// one entry, and unmatched queries return no samples.
type answers []struct {
	fragments []string
	value     float64
}

func (a answers) Query(_ context.Context, query string, _ time.Time, _ ...promv1.Option) (model.Value, promv1.Warnings, error) {
	for _, answer := range a {
		if containsAll(query, answer.fragments) {
			return model.Vector{{Value: model.SampleValue(answer.value)}}, nil, nil
		}
	}
	return model.Vector{}, nil, nil
}

func containsAll(query string, fragments []string) bool {
	for _, fragment := range fragments {
		if !strings.Contains(query, fragment) {
			return false
		}
	}
	return true
}

type result struct {
	value model.Value
	err   error
}

func (r result) Query(context.Context, string, time.Time, ...promv1.Option) (model.Value, promv1.Warnings, error) {
	return r.value, nil, r.err
}

func analysis(t *testing.T, api API) Analysis {
	t.Helper()
	profiles, err := ParseProfiles([]byte(engineProfile))
	if err != nil {
		t.Fatal(err)
	}
	return Analysis{Client: Client{API: api, Now: time.Now}, Namespace: "ns", Screener: "screener", Profile: profiles["engine"]}
}

var (
	stable = rollout.Subject{Version: "1", Pods: []string{"v1-a", "v1-b"}}
	canary = rollout.Subject{Version: "2", Pods: []string{"v2-a"}}

	custom        = judge.Signal{Name: "custom"}
	firstTokenP50 = judge.Signal{Name: "ttft", Quantile: 0.5}
	firstTokenP99 = judge.Signal{Name: "ttft", Quantile: 0.99}
	signals       = []judge.Signal{errorRate, custom, firstTokenP50, firstTokenP99}
)

func TestCompare(t *testing.T) {
	a := analysis(t, answers{
		{[]string{"overflow_total", `from_revision="2"`}, 10},
		{[]string{"selection_total", `revision="1"`}, 910},
		{[]string{"selection_total", `revision="2"`}, 90},
		{[]string{"requests{", `"v1-a|v1-b"`}, 910},
		{[]string{"requests{", "v2-a"}, 60},
		{[]string{"error_rate{", "v1-a"}, 0},
		{[]string{"error_rate{", "v2-a"}, 0.25},
		{[]string{"hit_rate{", "v1-a"}, math.NaN()},
		{[]string{"hit_rate{", "v2-a"}, 0.5},
		{[]string{"custom{", "v2-a"}, 0.02},
		{[]string{"ttft{", "v2-a", `q="0.5"`}, 0.03},
		{[]string{"ttft{", "v2-a", `q="0.99"`}, 0.4},
	})
	got, err := a.Compare(context.Background(), stable, canary, signals, time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	if got.Drawn != 1000 || got.ObservedShare != 0.1 || got.OverflowRate != 0.1 {
		t.Errorf("drawn %v, share %v, overflow %v; want 1000, 0.1, 0.1", got.Drawn, got.ObservedShare, got.OverflowRate)
	}
	// The canary was sent 90 requests, finished 60, and 45 of them succeeded.
	want := map[judge.Signal]float64{errorRate: 0.5, hitRate: 0.5, custom: 0.02, firstTokenP50: 0.03, firstTokenP99: 0.4}
	for signal, value := range want {
		if read := got.Canary.Signals[signal]; read == nil || *read != value {
			t.Errorf("%s = %v, want %v", signal, read, value)
		}
	}
	if rate := got.Stable.Signals[errorRate]; rate == nil || *rate != 0 {
		t.Errorf("error rate of stable = %v, want 0", rate)
	}
	if got.Canary.HitRate == nil || *got.Canary.HitRate != 0.5 {
		t.Errorf("hit rate = %v, want 0.5", got.Canary.HitRate)
	}
	if got.Stable.HitRate != nil || got.Stable.Signals[custom] != nil {
		t.Error("a signal without observations must be nil")
	}
}

func TestErrorRateIsReadOnlyForItsCriterion(t *testing.T) {
	a := analysis(t, answers{{[]string{"requests{"}, 60}, {[]string{"custom{"}, 1}})
	got, err := a.Compare(context.Background(), stable, canary, []judge.Signal{custom}, time.Minute)
	if err != nil || got.Canary.Signals[errorRate] != nil {
		t.Errorf("Compare() = %+v, %v; want no error rate", got, err)
	}
}

func TestCompareNeedsTheErrorRateOfFinishedRequests(t *testing.T) {
	a := analysis(t, answers{{[]string{"requests{"}, 60}})
	if _, err := a.Compare(context.Background(), stable, canary, signals, time.Minute); err == nil || !strings.Contains(err.Error(), ErrorRate) {
		t.Errorf("Compare() = %v, want an error about %s", err, ErrorRate)
	}
}

func TestWarmKeepsAMissingHitRate(t *testing.T) {
	served := answers{{[]string{"requests{"}, 40}}
	for name, test := range map[string]struct {
		answers answers
		want    *float64
	}{
		"hit_rate": {append(served, answers{{[]string{"hit_rate{"}, 0.5}}...), new(0.5)},
		"no_data":  {served, nil},
	} {
		t.Run(name, func(t *testing.T) {
			got, err := analysis(t, test.answers).Warm(context.Background(), canary, time.Minute, 3)
			if err != nil {
				t.Fatal(err)
			}
			if len(got) != 3 || got[0].Requests != 40 {
				t.Fatalf("Warm() = %v, want 3 samples with 40 requests", got)
			}
			if rate := got[0].HitRate; (rate == nil) != (test.want == nil) || rate != nil && *rate != *test.want {
				t.Errorf("hit rate = %v, want %v", rate, test.want)
			}
		})
	}
}

func TestCheckNamesTheSignal(t *testing.T) {
	one := &model.Sample{Value: 1}
	tests := map[string]struct {
		api  API
		want string
	}{
		"every_signal":   {result{value: model.Vector{one}}, ""},
		"scalar":         {result{value: &model.Scalar{Value: 1}}, ""},
		"empty":          {answers{{[]string{"requests{"}, 1}, {[]string{"error_rate{"}, 0}, {[]string{"hit_rate{"}, 0}, {[]string{"custom{"}, 1}}, "no data for ttft p50, ttft p99"},
		"not_a_number":   {answers{{[]string{"error_rate{"}, math.NaN()}, {[]string{"{"}, 1}}, "no data for errorRate"},
		"error":          {result{err: errors.New("bad query")}, "signal requests: "},
		"several_series": {result{value: model.Vector{one, one}}, "returned 2 series"},
	}
	for name, test := range tests {
		t.Run(name, func(t *testing.T) {
			err := analysis(t, test.api).Check(context.Background(), stable, signals, time.Minute)
			if test.want == "" && err != nil || test.want != "" && (err == nil || !strings.Contains(err.Error(), test.want)) {
				t.Errorf("Check() = %v, want %q", err, test.want)
			}
		})
	}
}

func TestProfileMayLeaveOutTheHitRate(t *testing.T) {
	a := analysis(t, answers{{[]string{"hit_rate{"}, math.NaN()}, {[]string{"{"}, 1}})
	delete(a.Profile, HitRate)
	if err := a.Check(context.Background(), stable, signals, time.Minute); err != nil {
		t.Errorf("Check() = %v", err)
	}
}

func TestSignalsTellWhichNeedAQuantile(t *testing.T) {
	want := map[string]bool{Requests: false, ErrorRate: false, HitRate: false, "custom": false, "ttft": true}
	if got := analysis(t, nil).Profile.Signals(); !maps.Equal(got, want) {
		t.Errorf("Signals() = %v, want %v", got, want)
	}
}

func TestInvalidProfiles(t *testing.T) {
	tests := map[string]struct{ old, new, want string }{
		"required_signal_missing":   {"requests:", "hitRate2:", "signal requests is required"},
		"malformed_template":        {`hit_rate{pod=~"{{.Pods}}"}`, `hit_rate{pod=~"{{.Pods"}`, "hitRate"},
		"unknown_variable":          {`hit_rate{pod=~"{{.Pods}}"}`, "x{{.Revision}}", "Revision"},
		"quantile_of_a_hit_rate":    {`hit_rate{pod=~"{{.Pods}}"}`, "x{{.Quantile}}", "hitRate must not use {{.Quantile}}"},
		"profile_that_is_no_object": {"\nengine:", "\nother: text\nengine:", "parse metrics profiles"},
	}
	for name, test := range tests {
		t.Run(name, func(t *testing.T) {
			_, err := ParseProfiles([]byte(strings.Replace(engineProfile, test.old, test.new, 1)))
			if err == nil || !strings.Contains(err.Error(), test.want) {
				t.Errorf("ParseProfiles() = %v, want %q", err, test.want)
			}
		})
	}
}

func TestSelectMergesQueriesOverTheProfile(t *testing.T) {
	profiles, err := ParseProfiles([]byte(engineProfile))
	if err != nil {
		t.Fatal(err)
	}
	unchanged := profiles["engine"].Signals()
	tests := map[string]struct {
		profile string
		queries map[string]string
		want    map[string]bool
		problem string
	}{
		"nothing_to_merge": {"engine", nil, unchanged, ""},
		"added_replaced_and_removed": {
			"engine",
			map[string]string{"queue": "queue{{.Quantile}}", "ttft": "mean_ttft", HitRate: ""},
			map[string]bool{Requests: false, ErrorRate: false, "custom": false, "ttft": false, "queue": true}, "",
		},
		"unknown_profile":         {"typo", nil, nil, `no metrics profile "typo"`},
		"unknown_variable":        {"engine", map[string]string{"queue": "{{.Pod}}"}, nil, "metrics.signals: render signal queue"},
		"malformed_template":      {"engine", map[string]string{"queue": "{{.Pods"}, nil, "metrics.signals: parse signal queue"},
		"required_signal_removed": {"engine", map[string]string{Requests: ""}, nil, "signal requests is required"},
		"quantile_of_a_hit_rate":  {"engine", map[string]string{HitRate: "x{{.Quantile}}"}, nil, "hitRate must not use {{.Quantile}}"},
	}
	for name, test := range tests {
		t.Run(name, func(t *testing.T) {
			got, err := profiles.Select(test.profile, test.queries)
			if test.problem == "" && err != nil || test.problem != "" && (err == nil || !strings.Contains(err.Error(), test.problem)) {
				t.Fatalf("Select() = %v, want %q", err, test.problem)
			}
			if err == nil && !maps.Equal(got.Signals(), test.want) {
				t.Errorf("signals = %v, want %v", got.Signals(), test.want)
			}
			if !maps.Equal(profiles["engine"].Signals(), unchanged) {
				t.Error("the queries of one resource changed the profile for all")
			}
		})
	}
}
