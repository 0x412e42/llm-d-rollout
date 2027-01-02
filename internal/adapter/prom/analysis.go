package prom

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"time"

	"k8s.io/utils/ptr"

	"llm-d-rollout/internal/rollout"
)

type Analysis struct {
	Client
	Namespace string
	Screener  string
	Profile   Profile
}

type sample struct {
	Analysis
	window time.Duration
	at     time.Time
}

func (a Analysis) Check(ctx context.Context, subject rollout.Subject, signals []rollout.Signal, window time.Duration) error {
	signals = withTraffic(signals)
	values, err := sample{a, window, a.Now()}.read(ctx, subject, signals)
	if err != nil {
		return err
	}
	var empty []string
	for _, signal := range signals {
		if a.Profile.Defines(signal.Name) && values[signal] == nil {
			empty = append(empty, signal.String())
		}
	}
	if len(empty) > 0 {
		return fmt.Errorf("no data for %s in the last %s from the pods of version %s", strings.Join(empty, ", "), window, subject.Version)
	}
	return nil
}

func (a Analysis) Compare(ctx context.Context, stable, canary rollout.Subject, signals []rollout.Signal, window time.Duration) (rollout.Comparison, error) {
	s := sample{a, window, a.Now()}
	var comparison rollout.Comparison
	var err error
	if comparison.Stable, err = s.stats(ctx, stable, signals); err != nil {
		return rollout.Comparison{}, err
	}
	if comparison.Canary, err = s.stats(ctx, canary, signals); err != nil {
		return rollout.Comparison{}, err
	}
	if err := s.addSplit(ctx, stable.Version, canary.Version, &comparison); err != nil {
		return rollout.Comparison{}, err
	}
	return comparison, nil
}

func (a Analysis) Warm(ctx context.Context, subject rollout.Subject, window time.Duration, windows int) ([]rollout.CacheSample, error) {
	now := a.Now()
	samples := make([]rollout.CacheSample, 0, windows)
	for i := windows - 1; i >= 0; i-- {
		s := sample{a, window, now.Add(-time.Duration(i) * window)}
		values, err := s.read(ctx, subject, withTraffic(nil))
		if err != nil {
			return nil, err
		}
		samples = append(samples, rollout.CacheSample{Requests: ptr.Deref(values[requests], 0), HitRate: values[hitRate]})
	}
	return samples, nil
}

func (s sample) stats(ctx context.Context, subject rollout.Subject, signals []rollout.Signal) (rollout.Stats, error) {
	selected, err := s.selections(ctx, subject.Version)
	if err != nil {
		return rollout.Stats{}, err
	}
	values, err := s.read(ctx, subject, withTraffic(signals))
	if err != nil {
		return rollout.Stats{}, err
	}
	stats := rollout.Stats{Requests: selected, HitRate: values[hitRate], Signals: values}
	if slices.Contains(signals, errorRate) {
		finished := ptr.Deref(values[requests], 0)
		if finished > 0 && values[errorRate] == nil {
			return rollout.Stats{}, fmt.Errorf("signal %s: no data for version %s, although it finished requests", errorRate, subject.Version)
		}
		succeeded := finished * max(0, 1-ptr.Deref(values[errorRate], 0))
		values[errorRate] = new(ratio(max(0, selected-succeeded), selected))
	}
	return stats, nil
}

func withTraffic(signals []rollout.Signal) []rollout.Signal {
	all := []rollout.Signal{requests, hitRate}
	for _, signal := range signals {
		if !slices.Contains(all, signal) {
			all = append(all, signal)
		}
	}
	return all
}

// read leaves out signals without data and signals the profile does not define.
func (s sample) read(ctx context.Context, subject rollout.Subject, signals []rollout.Signal) (map[rollout.Signal]*float64, error) {
	values := map[rollout.Signal]*float64{}
	for _, signal := range signals {
		if !s.Profile.Defines(signal.Name) {
			continue
		}
		query, err := s.Profile.Render(signal, s.Namespace, subject.Pods, s.window)
		if err != nil {
			return nil, err
		}
		value, err := s.number(ctx, query, s.at)
		if err != nil {
			return nil, fmt.Errorf("signal %s: %w", signal, err)
		}
		if value != nil {
			values[signal] = value
		}
	}
	return values, nil
}
