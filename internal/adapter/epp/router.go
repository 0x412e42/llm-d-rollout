package epp

import (
	"context"
	"fmt"
	"math"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"llm-d-rollout/internal/rollout"
)

// shareTolerance covers only rounding: a percent and a split by pods can differ by
// less than one pod's share.
const shareTolerance = 1e-6

type Gauges interface {
	// GatingShares returns the share per version for each Endpoint Picker pod.
	GatingShares(ctx context.Context, namespace, screener string) (map[string]map[string]float64, error)
}

type Router struct {
	// Reader must not be cached, because the write depends on a fresh read.
	Reader       client.Reader
	Writer       client.Writer
	Gauges       Gauges
	ConfigMap    types.NamespacedName
	Key          string
	ScreenerName string
	ClassLabel   string
	ClassValues  map[rollout.Class]string
}

func (r *Router) Screener(ctx context.Context) (Screener, error) {
	_, doc, err := r.load(ctx)
	if err != nil {
		return Screener{}, err
	}
	return doc.screener, nil
}

func (r *Router) SetShare(ctx context.Context, share float64) error {
	percent := math.Round(100*share*1e6) / 1e6
	return r.setSplit(ctx, map[rollout.Class]float64{rollout.ClassCanary: percent, rollout.ClassOld: 0, rollout.ClassPending: 0})
}

func (r *Router) SplitByPods(ctx context.Context) error {
	return r.setSplit(ctx, map[rollout.Class]float64{rollout.ClassOld: 0, rollout.ClassPending: 0})
}

func (r *Router) setSplit(ctx context.Context, percents map[rollout.Class]float64) error {
	configMap, doc, err := r.load(ctx)
	if err != nil {
		return err
	}
	if !doc.setSplit(r.ClassLabel, r.ClassValues, percents) {
		return nil
	}
	content, err := doc.render()
	if err != nil {
		return err
	}
	configMap.Data[r.Key] = content
	if err := r.Writer.Update(ctx, configMap); err != nil {
		return fmt.Errorf("update ConfigMap %s: %w", r.ConfigMap, err)
	}
	return nil
}

func (r *Router) VerifyShare(ctx context.Context, version string, share float64) (bool, error) {
	_, doc, err := r.load(ctx)
	if err != nil {
		return false, err
	}
	shares, err := r.Gauges.GatingShares(ctx, r.ConfigMap.Namespace, doc.screener.Name)
	if err != nil {
		return false, err
	}
	if len(shares) == 0 {
		return false, nil
	}
	for _, byVersion := range shares {
		if math.Abs(byVersion[version]-share) > shareTolerance {
			return false, nil
		}
	}
	return true, nil
}

func (r *Router) load(ctx context.Context) (*corev1.ConfigMap, *document, error) {
	configMap := &corev1.ConfigMap{}
	if err := r.Reader.Get(ctx, r.ConfigMap, configMap); err != nil {
		return nil, nil, fmt.Errorf("read ConfigMap %s: %w", r.ConfigMap, err)
	}
	content, exists := configMap.Data[r.Key]
	if !exists {
		return nil, nil, fmt.Errorf("ConfigMap %s has no key %s", r.ConfigMap, r.Key)
	}
	doc, err := parse(content, r.ScreenerName)
	if err != nil {
		return nil, nil, err
	}
	return configMap, doc, nil
}
