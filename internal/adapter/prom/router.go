package prom

import (
	"context"
	"fmt"

	"k8s.io/utils/ptr"

	"llm-d-rollout/internal/rollout/judge"
)

const (
	gatingShareMetric = "llm_d_epp_disaggregatedset_revision_gating_share"
	selectionMetric   = "llm_d_epp_disaggregatedset_revision_selection_total"
	overflowMetric    = "llm_d_epp_disaggregatedset_revision_overflow_total"
)

func (c Client) GatingShares(ctx context.Context, namespace, screener string) (map[string]map[string]float64, error) {
	query := fmt.Sprintf("%s{namespace=%q,plugin_name=%q}", gatingShareMetric, namespace, screener)
	samples, err := c.vector(ctx, query, c.Now())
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

func (s sample) selections(ctx context.Context, version string) (float64, error) {
	return s.routed(ctx, selectionMetric, fmt.Sprintf("revision=%q", version))
}

// addSplit leaves out the requests whose header names a version, because the
// split does not apply to them.
func (s sample) addSplit(ctx context.Context, stable, canary string, comparison *judge.Comparison) error {
	const drawn = `revision=%q,source!="header"`
	stableDrawn, err := s.routed(ctx, selectionMetric, fmt.Sprintf(drawn, stable))
	if err != nil {
		return err
	}
	canaryKept, err := s.routed(ctx, selectionMetric, fmt.Sprintf(drawn, canary))
	if err != nil {
		return err
	}
	overflowed, err := s.routed(ctx, overflowMetric, fmt.Sprintf("from_revision=%q", canary))
	if err != nil {
		return err
	}
	canaryDrawn := canaryKept + overflowed
	comparison.Drawn = stableDrawn + canaryKept
	comparison.ObservedShare = ratio(canaryDrawn, comparison.Drawn)
	comparison.OverflowRate = ratio(overflowed, canaryDrawn)
	return nil
}

// routed returns 0 for a counter without series: the router creates them with
// the first request.
func (s sample) routed(ctx context.Context, metric, matchers string) (float64, error) {
	query := fmt.Sprintf("sum(increase(%s{namespace=%q,plugin_name=%q,%s}[%s]))",
		metric, s.Namespace, s.Screener, matchers, promDuration(s.window))
	count, err := s.number(ctx, query, s.at)
	return ptr.Deref(count, 0), err
}
