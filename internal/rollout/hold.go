package rollout

import (
	"context"
	"time"
)

// Holds has the start of each hold, or zero while it is off. The warm-ups run from
// StepStartedAt instead, and low traffic is counted in Inconclusive.
type Holds struct {
	// DisruptedAt is when the current hold for cold stable pods began. Every
	// rollout starts with one.
	DisruptedAt time.Time
	// BelowStableSince is when the current hold for a low canary hit rate began.
	BelowStableSince time.Time
	// RouterRestartedAt is when a router pod last started, until the hit rates
	// have settled again.
	RouterRestartedAt time.Time
}

func (h Holds) withoutPause(pausedAt, now time.Time) Holds {
	return Holds{
		DisruptedAt:       withoutPause(h.DisruptedAt, pausedAt, now),
		BelowStableSince:  withoutPause(h.BelowStableSince, pausedAt, now),
		RouterRestartedAt: withoutPause(h.RouterRestartedAt, pausedAt, now),
	}
}

func withoutPause(heldSince, pausedAt, now time.Time) time.Time {
	switch {
	case heldSince.IsZero():
		return heldSince
	case heldSince.After(pausedAt):
		return now
	default:
		return heldSince.Add(now.Sub(pausedAt))
	}
}

// Hold keeps the rollout from going on until a condition is met.
type Hold interface {
	// detect starts the hold if its cause has appeared, and reports whether it is
	// on. Repeating it within a tick changes nothing, except for the holds that
	// judge a sample: those run once per sample.
	detect(ctx context.Context, t *tick) (bool, error)
	deadline(t *tick) time.Time
	// settle ends the hold if its condition is met, or schedules the next look.
	settle(ctx context.Context, t *tick) error
	onTimeout(t *tick)
}

func (t *tick) waitFor(ctx context.Context, holds ...Hold) (bool, error) {
	for _, hold := range holds {
		held, err := hold.detect(ctx, t)
		if err != nil {
			return false, err
		}
		if !held {
			continue
		}
		if t.timedOut(hold) {
			return true, nil
		}
		return true, hold.settle(ctx, t)
	}
	return false, nil
}

func (t *tick) timedOut(hold Hold) bool {
	if t.now.Before(hold.deadline(t)) {
		return false
	}
	hold.onTimeout(t)
	return true
}
