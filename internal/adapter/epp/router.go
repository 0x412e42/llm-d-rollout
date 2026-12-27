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

const shareTolerance = 0.005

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

func (r *Router) SetShare(ctx context.Context, percent int) error {
	configMap, doc, err := r.load(ctx)
	if err != nil {
		return err
	}
	if !doc.setSplit(r.ClassLabel, r.ClassValues, percent) {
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

func (r *Router) VerifyShare(ctx context.Context, version string, percent int) (bool, error) {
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
		if math.Abs(byVersion[version]-float64(percent)/100) > shareTolerance {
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
