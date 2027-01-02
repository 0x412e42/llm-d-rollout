// Package layout plans how many pods each version runs and how traffic is split
// between them, one change at a time.
package layout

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

type Layout struct {
	Split Split
	// Percent is set only with SplitPercent.
	Percent int
	Canary  int
	Stable  int
}

type Pool struct {
	Replicas int
	MaxSurge int
}

func (p Pool) LayoutFor(percent int) Layout {
	total := p.Replicas
	if percent*total < 100 {
		canary := min(percent, 1)
		return Layout{Split: SplitPercent, Percent: percent, Canary: canary, Stable: min(total, p.MaxPods()-canary)}
	}
	canary := (percent*total + 99) / 100
	if percent < 100 {
		canary = min(canary, total-1)
	}
	return Layout{Split: SplitPods, Canary: canary, Stable: total - canary}
}

func (p Pool) MaxPods() int {
	return p.Replicas + p.MaxSurge
}

func (l Layout) Share() float64 {
	if l.Split == SplitHandover || l.Split == SplitPods {
		return float64(l.Canary) / float64(l.Canary+l.Stable)
	}
	return float64(l.Percent) / 100
}

func (l Layout) Pods() int {
	return l.Canary + l.Stable
}

// Next returns the layout one change closer to target, or l once it is reached.
func (l Layout) Next(target Layout, maxPods int) Layout {
	switch {
	case l.Split == SplitHandover && l.Stable == 0:
		// Any other change would list a share for stable before it has a pod.
		l.Split = SplitPods
		return l
	case target.Canary == 0 && l.Stable < target.Stable && l.Pods() < maxPods:
		// Stable is complete before the last canary pod loses its traffic.
		l.Stable++
		return l
	}
	if l.Split != target.Split {
		return l.towardsSplit(target, maxPods)
	}
	switch {
	case target.Percent < l.Percent:
		l.Percent = target.Percent
	case l.Canary != target.Canary:
		return l.resizeCanary(target.Canary, maxPods)
	case l.Stable > target.Stable:
		l.Stable--
	case l.Stable < target.Stable:
		l.Stable++
	default:
		l.Percent = target.Percent
	}
	return l
}

// towardsSplit changes the split at one canary pod. If the canary already has
// traffic, the pool shrinks to the target size first: any percent below one pod is
// less than the share of that pod, so the share does not fall.
func (l Layout) towardsSplit(target Layout, maxPods int) Layout {
	switch {
	case l.Split == SplitHandover:
		l.Split, l.Percent = target.Split, target.Percent
	case l.Canary != 1:
		return l.resizeCanary(1, maxPods)
	case l.Stable == 0 && target.Split == SplitPercent:
		l.Stable++
	case target.Split == SplitPods && target.Stable == 0 && target.Canary == 1 && l.Percent < 100:
		// The only stable pod may leave once it gets no traffic.
		l.Percent = 100
	case target.Split == SplitPods && l.Pods() > target.Pods() && l.Percent > 0:
		// A canary pod without traffic does not replace the stable one yet.
		l.Stable--
	default:
		l.Split, l.Percent = SplitHandover, 0
	}
	return l
}

func (l Layout) resizeCanary(count, maxPods int) Layout {
	hasRoom := l.Pods() < maxPods
	switch {
	case l.Canary < count && hasRoom:
		l.Canary++
	case l.Canary < count:
		l.Stable--
	case hasRoom:
		l.Stable++
	default:
		l.Canary--
	}
	return l
}

func FormatShare(share float64) string {
	return fmt.Sprintf("%.3g%%", 100*share)
}
