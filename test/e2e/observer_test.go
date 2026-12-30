//go:build e2e

package e2e

import (
	"slices"
	"testing"
	"time"

	corev1 "k8s.io/api/core/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"
)

// observer follows the pods of both versions and the canary's share while pods
// are replaced.
type observer struct {
	t      *testing.T
	stop   chan struct{}
	done   chan struct{}
	most   int
	fewest int
	shares []float64
}

func (p *pool) observeReplacement() *observer {
	o := &observer{t: p.T, stop: make(chan struct{}), done: make(chan struct{}), fewest: int(^uint(0) >> 1)}
	router := p.anyPod(client.MatchingLabels{"llm-d-router-standalone": "router-epp"}).Name
	ticker := time.NewTicker(500 * time.Millisecond)
	go func() {
		defer close(o.done)
		defer ticker.Stop()
		for {
			select {
			case <-o.stop:
				return
			case <-p.T.Context().Done():
				return
			case <-ticker.C:
				o.countPods(p)
				o.readShare(p, router)
			}
		}
	}()
	return o
}

func (o *observer) countPods(p *pool) {
	var pods corev1.PodList
	if err := kube.List(p.T.Context(), &pods, client.InNamespace(p.Name), client.HasLabels{"revision"}); err != nil {
		return
	}
	running, ready := 0, 0
	for _, pod := range pods.Items {
		// The containers of a finished pod have exited, so it holds no GPU.
		finished := pod.Status.Phase == corev1.PodSucceeded || pod.Status.Phase == corev1.PodFailed
		if finished || !slices.Contains([]string{"v1", "v2"}, pod.Labels["revision"]) {
			continue
		}
		running++
		if pod.DeletionTimestamp.IsZero() && slices.ContainsFunc(pod.Status.Conditions, func(c corev1.PodCondition) bool {
			return c.Type == corev1.PodReady && c.Status == corev1.ConditionTrue
		}) {
			ready++
		}
	}
	o.most, o.fewest = max(o.most, running), min(o.fewest, ready)
}

func (o *observer) readShare(p *pool, router string) {
	metrics, err := p.scrape(router+":9090", "llm_d_epp_disaggregatedset_revision_gating_share")
	if err != nil {
		return
	}
	for _, metric := range metrics {
		for _, label := range metric.GetLabel() {
			if label.GetName() == "revision" && label.GetValue() == "v2" {
				o.record(metric.GetGauge().GetValue())
			}
		}
	}
}

func (o *observer) record(share float64) {
	if len(o.shares) == 0 || o.shares[len(o.shares)-1] != share {
		o.shares = append(o.shares, share)
	}
}

// assert expects the share to rise by at most one of 4 pods at a time.
func (o *observer) assert(mostPods, fewestReady int) {
	o.t.Helper()
	close(o.stop)
	<-o.done
	if o.most != mostPods || o.fewest != fewestReady {
		o.t.Errorf("at most %d pods and at least %d ready, want %d and %d", o.most, o.fewest, mostPods, fewestReady)
	}
	o.t.Logf("canary shares: %.3f", o.shares)
	if len(o.shares) == 0 || o.shares[len(o.shares)-1] != 1 {
		o.t.Fatalf("shares = %.3f, want them to end at 1", o.shares)
	}
	for i := 1; i < len(o.shares); i++ {
		if step := o.shares[i] - o.shares[i-1]; step < 0 || step > 0.25+1e-6 {
			o.t.Errorf("the share jumps from %.3f to %.3f", o.shares[i-1], o.shares[i])
		}
	}
}

func (p *pool) assertNoFailures() {
	p.T.Helper()
	if failures := p.load.failures(); len(failures) > 0 {
		p.T.Errorf("client requests failed: %v", failures)
	}
}
