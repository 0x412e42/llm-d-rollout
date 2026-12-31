package rollout

import (
	"fmt"
	"testing"
)

func layoutSpec(stableReplicas, maxSurge int) Spec {
	return Spec{StableReplicas: stableReplicas, Replacement: Replacement{MaxSurge: maxSurge}}
}

func TestLayoutForWeight(t *testing.T) {
	tests := []struct {
		pods, maxSurge, percent int
		want                    layout
	}{
		{10, 1, 0, layout{SplitPercent, 0, 0, 10}},
		{10, 1, 5, layout{SplitPercent, 5, 1, 10}},
		{10, 0, 5, layout{SplitPercent, 5, 1, 9}},
		{10, 1, 10, layout{SplitPods, 0, 1, 9}},
		{10, 1, 15, layout{SplitPods, 0, 2, 8}},
		{10, 1, 50, layout{SplitPods, 0, 5, 5}},
		{10, 1, 99, layout{SplitPods, 0, 9, 1}},
		{10, 1, 100, layout{SplitPods, 0, 10, 0}},
		{3, 1, 33, layout{SplitPercent, 33, 1, 3}},
		{1, 1, 50, layout{SplitPercent, 50, 1, 1}},
		{1, 1, 100, layout{SplitPods, 0, 1, 0}},
	}
	for _, test := range tests {
		t.Run(fmt.Sprintf("%d%%_of_%d_surge_%d", test.percent, test.pods, test.maxSurge), func(t *testing.T) {
			if got := layoutSpec(test.pods, test.maxSurge).layoutFor(test.percent); got != test.want {
				t.Errorf("layoutFor() = %+v, want %+v", got, test.want)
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
			spec := layoutSpec(pods, maxSurge)
			t.Run(fmt.Sprintf("%d_pods_surge_%d", pods, maxSurge), func(t *testing.T) {
				for from := 0; from <= 100; from++ {
					for to := 0; to <= 100; to++ {
						assertMove(t, spec, spec.layoutFor(from), spec.layoutFor(to))
					}
				}
			})
		}
	}
}

func assertMove(t *testing.T, spec Spec, from, target layout) {
	t.Helper()
	current := from
	for range 10 * spec.maxPods() {
		next := current.next(target, spec.maxPods())
		if next == current {
			if current != target {
				t.Fatalf("%+v to %+v: stuck at %+v", from, target, current)
			}
			return
		}
		assertChange(t, spec, current, next)
		if target.share() > from.share() && next.share() < current.share()-1e-9 {
			t.Fatalf("%+v to %+v: %+v to %+v lowers the share", from, target, current, next)
		}
		current = next
	}
	t.Fatalf("%+v to %+v: not reached", from, target)
}

func assertChange(t *testing.T, spec Spec, current, next layout) {
	t.Helper()
	if next.pods() > spec.maxPods() || next.pods() < spec.maxPods()-1 {
		t.Fatalf("%+v to %+v: %d pods, want %d or one less", current, next, next.pods(), spec.maxPods())
	}
	// A pod that was just added is not Ready yet.
	if next.split != SplitPods && min(current.stable, next.stable) == 0 && next.share() < 1 && current.canary > 0 {
		t.Fatalf("%+v to %+v: nothing serves the share of stable", current, next)
	}
	unlisted := current.split == SplitPods || next.split == SplitPods
	if current.split != next.split && unlisted && current.share() != next.share() {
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
			spec := layoutSpec(pods, maxSurge)
			t.Run(fmt.Sprintf("%d_pods_surge_%d", pods, maxSurge), func(t *testing.T) {
				for weight := 1; weight <= 100; weight++ {
					target := spec.layoutFor(weight)
					for from := spec.layoutFor(0); from != target; {
						from = from.next(target, spec.maxPods())
						assertReturn(t, spec, from)
					}
				}
			})
		}
	}
}

func assertReturn(t *testing.T, spec Spec, from layout) {
	t.Helper()
	target := spec.layoutFor(0)
	assertMove(t, spec, from, target)
	for current := from; current != target; current = current.next(target, spec.maxPods()) {
		serving := current.stable
		if current.share() > 0 {
			serving += current.canary
		}
		if want := spec.maxPods() - 1; serving < want {
			t.Fatalf("from %+v: %d pods serve at %+v, want %d", from, serving, current, want)
		}
	}
}

func TestMoveFromAnUnexpectedSize(t *testing.T) {
	spec := layoutSpec(4, 1)
	for _, from := range []layout{{SplitPercent, 0, 0, 2}, {SplitPercent, 0, 0, 7}, {SplitPods, 0, 5, 5}, {SplitPods, 0, 1, 1}} {
		for _, percent := range []int{0, 10, 50, 100} {
			current, target := from, spec.layoutFor(percent)
			for range 50 {
				current = current.next(target, spec.maxPods())
			}
			if current != target {
				t.Errorf("%+v to %+v: stuck at %+v", from, target, current)
			}
		}
	}
}
