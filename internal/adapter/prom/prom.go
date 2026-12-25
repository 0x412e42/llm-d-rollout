// Package prom reads Endpoint Picker and vLLM metrics from Prometheus.
package prom

import (
	"context"
	"fmt"
	"math"
	"regexp"
	"strings"
	"time"

	promv1 "github.com/prometheus/client_golang/api/prometheus/v1"
	"github.com/prometheus/common/model"

	"llm-d-rollout/internal/rollout"
)

const (
	gatingShareMetric = "llm_d_epp_disaggregatedset_revision_gating_share"
	selectionMetric   = "llm_d_epp_disaggregatedset_revision_selection_total"
	overflowMetric    = "llm_d_epp_disaggregatedset_revision_overflow_total"
	configLoadMetric  = "llm_d_epp_config_last_reload_success_timestamp_seconds"

	latencyQuantile = 0.95
)

type API interface {
	Query(ctx context.Context, query string, at time.Time, opts ...promv1.Option) (model.Value, promv1.Warnings, error)
}

type Client struct {
	API API
	Now func() time.Time
}

func (c Client) GatingShares(ctx context.Context, namespace, screener string) (map[string]map[string]float64, error) {
	samples, err := c.vector(ctx, gatingShare(namespace, screener), c.Now())
	if err != nil {
		return nil, err
	}
	shares := map[string]map[string]float64{}
	for _, sample := range samples {
		pod := string(sample.Metric["pod"])
		if shares[pod] == nil {
			shares[pod] = map[string]float64{}
		}
		shares[pod][string(sample.Metric["revision"])] = float64(sample.Value)
	}
	return shares, nil
}

// ConfigLoadedAt counts a process start as a load, because a restarted
// Endpoint Picker reads the file without reporting a reload.
func (c Client) ConfigLoadedAt(ctx context.Context, namespace, screener string) (map[string]time.Time, error) {
	loaded := map[string]time.Time{}
	for _, metric := range []string{configLoadMetric, "process_start_time_seconds"} {
		query := fmt.Sprintf("%s{namespace=%q} and on(pod) %s", metric, namespace, gatingShare(namespace, screener))
		samples, err := c.vector(ctx, query, c.Now())
		if err != nil {
			return nil, err
		}
		for _, sample := range samples {
			pod := string(sample.Metric["pod"])
			if at := time.UnixMilli(int64(float64(sample.Value) * 1000)); at.After(loaded[pod]) {
				loaded[pod] = at
			}
		}
	}
	return loaded, nil
}

func gatingShare(namespace, screener string) string {
	return fmt.Sprintf("%s{namespace=%q,plugin_name=%q}", gatingShareMetric, namespace, screener)
}

// Analysis compares two versions served by one screener.
type Analysis struct {
	Client
	Namespace string
	Screener  string
}

func (a Analysis) Compare(ctx context.Context, stable, canary rollout.Subject, window time.Duration) (rollout.Comparison, error) {
	at := a.Now()
	var comparison rollout.Comparison
	var err error
	if comparison.Stable, err = a.stats(ctx, stable, window, at); err != nil {
		return rollout.Comparison{}, err
	}
	if comparison.Canary, err = a.stats(ctx, canary, window, at); err != nil {
		return rollout.Comparison{}, err
	}
	// A revision header bypasses the split, so those requests say nothing about it.
	drawn := func(version string) (float64, error) {
		return a.scalar(ctx, a.increase(selectionMetric, fmt.Sprintf(`revision=%q,source!="header"`, version), window), at)
	}
	stableDrawn, err := drawn(stable.Version)
	if err != nil {
		return rollout.Comparison{}, err
	}
	canaryDrawn, err := drawn(canary.Version)
	if err != nil {
		return rollout.Comparison{}, err
	}
	overflowed, err := a.scalar(ctx, a.increase(overflowMetric, fmt.Sprintf("from_revision=%q", canary.Version), window), at)
	if err != nil {
		return rollout.Comparison{}, err
	}
	comparison.ObservedShare = ratio(canaryDrawn, stableDrawn+canaryDrawn)
	// Selections count the version after overflow.
	comparison.OverflowRate = ratio(overflowed, canaryDrawn+overflowed)
	return comparison, nil
}

func (a Analysis) stats(ctx context.Context, subject rollout.Subject, window time.Duration, at time.Time) (rollout.Stats, error) {
	selected, err := a.scalar(ctx, a.increase(selectionMetric, fmt.Sprintf("revision=%q", subject.Version), window), at)
	if err != nil {
		return rollout.Stats{}, err
	}
	completed, err := a.scalar(ctx, a.completed(subject, window), at)
	if err != nil {
		return rollout.Stats{}, err
	}
	stats := rollout.Stats{Requests: selected, ErrorRate: ratio(max(0, selected-completed), selected)}
	if stats.ITL, err = a.quantile(ctx, "vllm:inter_token_latency_seconds", subject, window, at); err != nil {
		return rollout.Stats{}, err
	}
	if stats.TTFT, err = a.quantile(ctx, "vllm:time_to_first_token_seconds", subject, window, at); err != nil {
		return rollout.Stats{}, err
	}
	return stats, nil
}

func (a Analysis) Warm(ctx context.Context, canary rollout.Subject, window time.Duration, windows int) ([]rollout.CacheSample, error) {
	now := a.Now()
	samples := make([]rollout.CacheSample, 0, windows)
	for i := windows - 1; i >= 0; i-- {
		at := now.Add(-time.Duration(i) * window)
		requests, err := a.scalar(ctx, a.completed(canary, window), at)
		if err != nil {
			return nil, err
		}
		hits, err := a.scalar(ctx, a.engineIncrease("vllm:prefix_cache_hits_total", canary, "", window), at)
		if err != nil {
			return nil, err
		}
		queries, err := a.scalar(ctx, a.engineIncrease("vllm:prefix_cache_queries_total", canary, "", window), at)
		if err != nil {
			return nil, err
		}
		samples = append(samples, rollout.CacheSample{Requests: requests, HitRate: ratio(hits, queries)})
	}
	return samples, nil
}

func (a Analysis) increase(metric, matchers string, window time.Duration) string {
	return fmt.Sprintf("sum(increase(%s{namespace=%q,plugin_name=%q,%s}[%s]))",
		metric, a.Namespace, a.Screener, matchers, promDuration(window))
}

// completed leaves out the finish reasons vLLM counts for failed requests.
func (a Analysis) completed(subject rollout.Subject, window time.Duration) string {
	return a.engineIncrease("vllm:request_success_total", subject, `,finished_reason!~"abort|error"`, window)
}

func (a Analysis) engineIncrease(metric string, subject rollout.Subject, matchers string, window time.Duration) string {
	return fmt.Sprintf("sum(increase(%s{%s%s}[%s]))", metric, a.pods(subject), matchers, promDuration(window))
}

func (a Analysis) quantile(ctx context.Context, histogram string, subject rollout.Subject, window time.Duration, at time.Time) (*float64, error) {
	query := fmt.Sprintf("histogram_quantile(%g, sum by (le) (rate(%s_bucket{%s}[%s])))",
		latencyQuantile, histogram, a.pods(subject), promDuration(window))
	samples, err := a.vector(ctx, query, at)
	if err != nil {
		return nil, err
	}
	if len(samples) == 0 || math.IsNaN(float64(samples[0].Value)) {
		return nil, nil
	}
	value := float64(samples[0].Value)
	return &value, nil
}

func (a Analysis) pods(subject rollout.Subject) string {
	names := make([]string, 0, len(subject.Pods))
	for _, pod := range subject.Pods {
		names = append(names, regexp.QuoteMeta(pod))
	}
	return fmt.Sprintf("namespace=%q,pod=~%q", a.Namespace, strings.Join(names, "|"))
}

func (c Client) scalar(ctx context.Context, query string, at time.Time) (float64, error) {
	samples, err := c.vector(ctx, query, at)
	if err != nil || len(samples) == 0 {
		return 0, err
	}
	return float64(samples[0].Value), nil
}

func (c Client) vector(ctx context.Context, query string, at time.Time) (model.Vector, error) {
	value, _, err := c.API.Query(ctx, query, at)
	if err != nil {
		return nil, fmt.Errorf("query %s: %w", query, err)
	}
	vector, ok := value.(model.Vector)
	if !ok {
		return nil, fmt.Errorf("query %s returned %s, want a vector", query, value.Type())
	}
	return vector, nil
}

func promDuration(d time.Duration) string {
	return fmt.Sprintf("%dms", d.Milliseconds())
}

func ratio(part, whole float64) float64 {
	if whole <= 0 {
		return 0
	}
	return part / whole
}
