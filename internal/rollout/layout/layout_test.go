package layout

import (
	"fmt"
	"testing"
)

func TestLayoutForWeight(t *testing.T) {
	tests := []struct {
		pods, maxSurge, percent int
		want                    Layout
	}{
		{10, 1, 0, Layout{SplitPercent, 0, 0, 10}},
		{10, 1, 5, Layout{SplitPercent, 5, 1, 10}},
		{10, 0, 5, Layout{SplitPercent, 5, 1, 9}},
		{10, 1, 10, Layout{SplitPods, 0, 1, 9}},
		{10, 1, 15, Layout{SplitPods, 0, 2, 8}},
		{10, 1, 50, Layout{SplitPods, 0, 5, 5}},
		{10, 1, 99, Layout{SplitPods, 0, 9, 1}},
		{10, 1, 100, Layout{SplitPods, 0, 10, 0}},
		{3, 1, 33, Layout{SplitPercent, 33, 1, 3}},
		{1, 1, 50, Layout{SplitPercent, 50, 1, 1}},
		{1, 1, 100, Layout{SplitPods, 0, 1, 0}},
	}
	for _, test := range tests {
		t.Run(fmt.Sprintf("%d%%_of_%d_surge_%d", test.percent, test.pods, test.maxSurge), func(t *testing.T) {
			if got := (Pool{test.pods, test.maxSurge}).LayoutFor(test.percent); got != test.want {
				t.Errorf("LayoutFor() = %+v, want %+v", got, test.want)
			}
		})
	}
}

// Every pair of weights is tried for small pools.
func TestMovesBetweenWeights(t *testing.T) {
	for pods := 1; pods <= 5; pods++ {
		for maxSurge := range 2 {
			if pods+maxSurge < 2 {
				continue
			}
			pool := Pool{pods, maxSurge}
			t.Run(fmt.Sprintf("%d_pods_surge_%d", pods, maxSurge), func(t *testing.T) {
				for from := 0; from <= 100; from++ {
					for to := 0; to <= 100; to++ {
						assertMove(t, pool, pool.LayoutFor(from), pool.LayoutFor(to))
					}
				}
			})
		}
	}
}

func assertMove(t *testing.T, pool Pool, from, target Layout) {
	t.Helper()
	current := from
	for range 10 * pool.MaxPods() {
		next := current.Next(target, pool.MaxPods())
		if next == current {
			if current != target {
				t.Fatalf("%+v to %+v: stuck at %+v", from, target, current)
			}
			return
		}
		assertChange(t, pool, current, next)
		if target.Share() > from.Share() && next.Share() < current.Share()-1e-9 {
			t.Fatalf("%+v to %+v: %+v to %+v lowers the share", from, target, current, next)
		}
		current = next
	}
	t.Fatalf("%+v to %+v: not reached", from, target)
}

func assertChange(t *testing.T, pool Pool, current, next Layout) {
	t.Helper()
	if next.Pods() > pool.MaxPods() || next.Pods() < pool.MaxPods()-1 {
		t.Fatalf("%+v to %+v: %d pods, want %d or one less", current, next, next.Pods(), pool.MaxPods())
	}
	// A pod that was just added is not Ready yet.
	if next.Split != SplitPods && min(current.Stable, next.Stable) == 0 && next.Share() < 1 && current.Canary > 0 {
		t.Fatalf("%+v to %+v: nothing serves the share of stable", current, next)
	}
	unlisted := current.Split == SplitPods || next.Split == SplitPods
	if current.Split != next.Split && unlisted && current.Share() != next.Share() {
		t.Fatalf("%+v to %+v: the share jumps", current, next)
	}
}

// A rollback can begin at any layout on the way to a weight.
func TestReturnFromEveryLayoutKeepsServing(t *testing.T) {
	for pods := 1; pods <= 5; pods++ {
		for maxSurge := range 2 {
			if pods+maxSurge < 2 {
				continue
			}
			pool := Pool{pods, maxSurge}
			t.Run(fmt.Sprintf("%d_pods_surge_%d", pods, maxSurge), func(t *testing.T) {
				for weight := 1; weight <= 100; weight++ {
					target := pool.LayoutFor(weight)
					for from := pool.LayoutFor(0); from != target; {
						from = from.Next(target, pool.MaxPods())
						assertReturn(t, pool, from)
					}
				}
			})
		}
	}
}

func assertReturn(t *testing.T, pool Pool, from Layout) {
	t.Helper()
	target := pool.LayoutFor(0)
	assertMove(t, pool, from, target)
	for current := from; current != target; current = current.Next(target, pool.MaxPods()) {
		serving := current.Stable
		if current.Share() > 0 {
			serving += current.Canary
		}
		if want := pool.MaxPods() - 1; serving < want {
			t.Fatalf("from %+v: %d pods serve at %+v, want %d", from, serving, current, want)
		}
	}
}

func TestMoveFromAnUnexpectedSize(t *testing.T) {
	pool := Pool{4, 1}
	for _, from := range []Layout{{SplitPercent, 0, 0, 2}, {SplitPercent, 0, 0, 7}, {SplitPods, 0, 5, 5}, {SplitPods, 0, 1, 1}} {
		for _, percent := range []int{0, 10, 50, 100} {
			current, target := from, pool.LayoutFor(percent)
			for range 50 {
				current = current.Next(target, pool.MaxPods())
			}
			if current != target {
				t.Errorf("%+v to %+v: stuck at %+v", from, target, current)
			}
		}
	}
}
