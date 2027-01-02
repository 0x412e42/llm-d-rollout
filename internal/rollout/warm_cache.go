package rollout

import (
	"context"
	"fmt"
	"time"

	"llm-d-rollout/internal/rollout/judge"
)

type warmCacheWait struct {
	// since is when the cache last changed. Windows that began before it would
	// include the earlier state.
	since    time.Time
	deadline time.Time
	interval time.Duration
	// oncePerInterval skips the metrics on a tick that comes early.
	oncePerInterval bool
	target          func() string
	warm            func(context.Context) (bool, error)
}

// waitForWarmCache schedules the next look until the cache is warm. Without a hit
// rate there is nothing to observe.
func (t *tick) waitForWarmCache(ctx context.Context, wait warmCacheWait) (bool, error) {
	if !t.spec.Profile.HitRate {
		return true, nil
	}
	next := wait.since.Add(t.spec.plateauTime())
	if wait.oncePerInterval {
		next = t.nextSample(next, wait.interval)
	}
	if t.now.Before(next) {
		t.waitUntil(earlier(next, wait.deadline), wait.target())
		return false, nil
	}
	warm, err := wait.warm(ctx)
	if err != nil {
		return false, err
	}
	if wait.oncePerInterval {
		t.state.LastSampleAt = t.now
	}
	if !warm {
		t.waitUntil(earlier(t.now.Add(wait.interval), wait.deadline), wait.target())
	}
	return warm, nil
}

func (t *tick) decideWarm(reason, message string) {
	if !t.spec.Profile.HitRate {
		t.decide("WarmUpSkipped", fmt.Sprintf("continuing without a check for a warm cache: the metrics profile %s has no hit rate", t.spec.Profile.Name))
		return
	}
	t.decide(reason, message)
}

// requiredHitRate is 0 if the hit rate of stable is unknown: then a plateau is
// enough.
func requiredHitRate(stable *float64, minPercent int) float64 {
	if stable == nil {
		return 0
	}
	return *stable * float64(minPercent) / 100
}

func (t *tick) settledHitRate(ctx context.Context, deployment Deployment) (hitRate float64, settled bool, err error) {
	samples, err := t.cacheSamples(ctx, deployment.subject())
	if err != nil || !judge.Plateaued(samples, t.spec.Limits) {
		return 0, false, err
	}
	return *samples[len(samples)-1].HitRate, true, nil
}

// averageHitRate returns nil if there is too little data.
func (t *tick) averageHitRate(ctx context.Context, subject Subject) (*float64, error) {
	samples, err := t.cacheSamples(ctx, subject)
	if err != nil {
		return nil, err
	}
	requests, hits := 0.0, 0.0
	for _, sample := range samples {
		if sample.HitRate == nil {
			continue
		}
		requests += sample.Requests
		hits += sample.Requests * *sample.HitRate
	}
	if requests < float64(t.spec.Limits.MinRequests) {
		return nil, nil
	}
	return new(hits / requests), nil
}

func (t *tick) cacheSamples(ctx context.Context, subject Subject) ([]judge.CacheSample, error) {
	samples, err := t.Metrics.Warm(ctx, subject, t.spec.Window, judge.WarmUpWindows)
	if err != nil {
		return nil, fmt.Errorf("read hit rate of version %s: %w", subject.Version, err)
	}
	return samples, nil
}
