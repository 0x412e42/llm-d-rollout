package prom

import (
	"context"
	"fmt"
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

func (a Analysis) Check(ctx context.Context, subject rollout.Subject, window time.Duration) error {
	values, err := sample{a, window, a.Now()}.read(ctx, subject, signals...)
	if err != nil {
		return err
	}
	var empty []string
	for _, signal := range signals {
		if a.Profile.Defines(signal) && values[signal] == nil {
			empty = append(empty, signal)
		}
	}
	if len(empty) > 0 {
		return fmt.Errorf("no data for %s in the last %s from the pods of version %s", strings.Join(empty, ", "), window, subject.Version)
	}
	return nil
}

func (a Analysis) Compare(ctx context.Context, stable, canary rollout.Subject, window time.Duration) (rollout.Comparison, error) {
	s := sample{a, window, a.Now()}
	var comparison rollout.Comparison
	var err error
	if comparison.Stable, err = s.stats(ctx, stable); err != nil {
		return rollout.Comparison{}, err
	}
	if comparison.Canary, err = s.stats(ctx, canary); err != nil {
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
		values, err := s.read(ctx, subject, Requests, HitRate)
		if err != nil {
			return nil, err
		}
		samples = append(samples, rollout.CacheSample{Requests: ptr.Deref(values[Requests], 0), HitRate: values[HitRate]})
	}
	return samples, nil
}

func (s sample) stats(ctx context.Context, subject rollout.Subject) (rollout.Stats, error) {
	selected, err := s.selections(ctx, subject.Version)
	if err != nil {
		return rollout.Stats{}, err
	}
	values, err := s.read(ctx, subject, signals...)
	if err != nil {
		return rollout.Stats{}, err
	}
	finished := ptr.Deref(values[Requests], 0)
	if finished > 0 && values[ErrorRate] == nil {
		return rollout.Stats{}, fmt.Errorf("signal %s: no data for version %s, although it finished requests", ErrorRate, subject.Version)
	}
	succeeded := finished * max(0, 1-ptr.Deref(values[ErrorRate], 0))
	return rollout.Stats{
		Requests:  selected,
		ErrorRate: ratio(max(0, selected-succeeded), selected),
		HitRate:   values[HitRate],
		ITL:       values[ITLP95],
		TTFT:      values[TTFTP50],
		TTFTP95:   values[TTFTP95],
		TTFTP99:   values[TTFTP99],
	}, nil
}

// read leaves out signals without data and signals the profile does not define.
func (s sample) read(ctx context.Context, subject rollout.Subject, names ...string) (map[string]*float64, error) {
	values := map[string]*float64{}
	for _, name := range names {
		if !s.Profile.Defines(name) {
			continue
		}
		query, err := s.Profile.Render(name, s.Namespace, subject.Pods, s.window)
		if err != nil {
			return nil, err
		}
		value, err := s.number(ctx, query, s.at)
		if err != nil {
			return nil, fmt.Errorf("signal %s: %w", name, err)
		}
		if value != nil {
			values[name] = value
		}
	}
	return values, nil
}
