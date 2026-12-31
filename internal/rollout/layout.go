package rollout

import "fmt"

type Split string

const (
	// SplitPercent lists the canary at a fixed percent, for shares below one pod.
	SplitPercent Split = "Percent"
	// SplitHandover lists the canary at the share its pods have, so that
	// switching between the other two does not change the share.
	SplitHandover Split = "Handover"
	// SplitPods leaves the canary unlisted: the router splits by Ready pods.
	SplitPods Split = "Pods"
)

type layout struct {
	split Split
	// percent is set only with SplitPercent.
	percent int
	canary  int
	stable  int
}

func (s Spec) layoutFor(percent int) layout {
	total := s.StableReplicas
	if percent*total < 100 {
		canary := min(percent, 1)
		return layout{split: SplitPercent, percent: percent, canary: canary, stable: min(total, s.maxPods()-canary)}
	}
	canary := (percent*total + 99) / 100
	if percent < 100 {
		// Rounding up must not remove the last stable pod.
		canary = min(canary, total-1)
	}
	return layout{split: SplitPods, canary: canary, stable: total - canary}
}

func (s Spec) maxPods() int {
	return s.StableReplicas + s.Replacement.MaxSurge
}

func (l layout) share() float64 {
	if l.split == SplitHandover || l.split == SplitPods {
		return float64(l.canary) / float64(l.canary+l.stable)
	}
	return float64(l.percent) / 100
}

func (l layout) pods() int {
	return l.canary + l.stable
}

// next returns the layout one change closer to target, or l once it is reached.
func (l layout) next(target layout, maxPods int) layout {
	switch {
	case l.split == SplitHandover && l.stable == 0:
		// Any other change would list a share for stable before it has a pod.
		l.split = SplitPods
		return l
	case target.canary == 0 && l.stable < target.stable && l.pods() < maxPods:
		// Stable is complete before the last canary pod loses its traffic.
		l.stable++
		return l
	}
	if l.split != target.split {
		return l.towardsSplit(target, maxPods)
	}
	switch {
	case target.percent < l.percent:
		l.percent = target.percent
	case l.canary != target.canary:
		return l.resizeCanary(target.canary, maxPods)
	case l.stable > target.stable:
		l.stable--
	case l.stable < target.stable:
		l.stable++
	default:
		l.percent = target.percent
	}
	return l
}

// towardsSplit changes the split at one canary pod. If the canary already has
// traffic, the pool shrinks to the target size first: any percent below one pod is
// less than the share of that pod, so the share does not fall.
func (l layout) towardsSplit(target layout, maxPods int) layout {
	switch {
	case l.split == SplitHandover:
		l.split, l.percent = target.split, target.percent
	case l.canary != 1:
		return l.resizeCanary(1, maxPods)
	case l.stable == 0 && target.split == SplitPercent:
		l.stable++
	case target.split == SplitPods && target.stable == 0 && target.canary == 1 && l.percent < 100:
		// The only stable pod may leave once it gets no traffic.
		l.percent = 100
	case target.split == SplitPods && l.pods() > target.pods() && l.percent > 0:
		// A canary pod without traffic does not replace the stable one yet.
		l.stable--
	default:
		l.split, l.percent = SplitHandover, 0
	}
	return l
}

func (l layout) resizeCanary(count, maxPods int) layout {
	hasRoom := l.pods() < maxPods
	switch {
	case l.canary < count && hasRoom:
		l.canary++
	case l.canary < count:
		l.stable--
	case hasRoom:
		l.stable++
	default:
		l.canary--
	}
	return l
}

func formatShare(share float64) string {
	return fmt.Sprintf("%.3g%%", 100*share)
}
