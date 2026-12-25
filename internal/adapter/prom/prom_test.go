package prom

import (
	"context"
	"math"
	"strings"
	"testing"
	"time"

	promv1 "github.com/prometheus/client_golang/api/prometheus/v1"
	"github.com/prometheus/common/model"

	"llm-d-rollout/internal/rollout"
)

// answers maps query fragments to values; a query must match every fragment of
// one entry, and unmatched queries return no samples.
type answers []struct {
	fragments []string
	value     float64
}

func (a answers) Query(_ context.Context, query string, _ time.Time, _ ...promv1.Option) (model.Value, promv1.Warnings, error) {
	for _, answer := range a {
		if containsAll(query, answer.fragments) {
			return model.Vector{{Metric: model.Metric{"pod": "epp-0"}, Value: model.SampleValue(answer.value)}}, nil, nil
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

func analysis(a answers) Analysis {
	return Analysis{Client: Client{API: a, Now: time.Now}, Namespace: "ns", Screener: "screener"}
}

var (
	stable = rollout.Subject{Version: "1", Pods: []string{"v1-a", "v1-b"}}
	canary = rollout.Subject{Version: "2", Pods: []string{"v2-a"}}
)

func TestCompare(t *testing.T) {
	a := analysis(answers{
		{[]string{"overflow_total", `from_revision="2"`}, 10},
		{[]string{"selection_total", `revision="1"`}, 910},
		{[]string{"selection_total", `revision="2"`}, 90},
		{[]string{"request_success_total", `pod=~"v1-a|v1-b"`}, 910},
		{[]string{"request_success_total", `pod=~"v2-a"`}, 45},
		{[]string{"inter_token_latency", "v2-a"}, 0.02},
		{[]string{"time_to_first_token", "v2-a"}, math.NaN()},
	})
	got, err := a.Compare(context.Background(), stable, canary, time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	if got.ObservedShare != 0.09 || got.OverflowRate != 0.1 {
		t.Errorf("share %v, overflow %v; want 0.09, 0.1", got.ObservedShare, got.OverflowRate)
	}
	if got.Stable.ErrorRate != 0 || got.Canary.ErrorRate != 0.5 {
		t.Errorf("error rates %v and %v, want 0 and 0.5", got.Stable.ErrorRate, got.Canary.ErrorRate)
	}
	if got.Canary.ITL == nil || *got.Canary.ITL != 0.02 {
		t.Errorf("ITL = %v, want 0.02", got.Canary.ITL)
	}
	if got.Canary.TTFT != nil || got.Stable.ITL != nil {
		t.Error("a latency without observations must be nil")
	}
}

func TestWarmReturnsHitRates(t *testing.T) {
	a := analysis(answers{
		{[]string{"request_success_total"}, 40},
		{[]string{"prefix_cache_hits_total"}, 30},
		{[]string{"prefix_cache_queries_total"}, 60},
	})
	got, err := a.Warm(context.Background(), canary, time.Minute, 3)
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 3 || got[0] != (rollout.CacheSample{Requests: 40, HitRate: 0.5}) {
		t.Errorf("Warm() = %v", got)
	}
}

func TestConfigLoadedAtCountsProcessStart(t *testing.T) {
	a := analysis(answers{
		{[]string{"config_last_reload_success"}, 0},
		{[]string{"process_start_time_seconds"}, 1000.5},
	})
	got, err := a.ConfigLoadedAt(context.Background(), "ns", "screener")
	if err != nil {
		t.Fatal(err)
	}
	if want := time.UnixMilli(1000500); !got["epp-0"].Equal(want) {
		t.Errorf("loaded at %v, want %v", got["epp-0"], want)
	}
}
