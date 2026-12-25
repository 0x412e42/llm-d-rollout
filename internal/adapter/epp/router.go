package epp

import (
	"context"
	"fmt"
	"math"
	"time"

	corev1 "k8s.io/api/core/v1"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"llm-d-rollout/internal/rollout"
)

// SplitUpdatedAnnotation is written in the same update as the split, so the
// write time survives a crash between the write and the status update.
const SplitUpdatedAnnotation = "rollout.llm-d.ai/split-updated-at"

const shareTolerance = 0.005

// Gauges reads what the Endpoint Picker reports about its active config.
type Gauges interface {
	// GatingShares returns the share per version for each Endpoint Picker pod.
	GatingShares(ctx context.Context, namespace, screener string) (map[string]map[string]float64, error)
	// ConfigLoadedAt returns when each Endpoint Picker pod last loaded its config.
	ConfigLoadedAt(ctx context.Context, namespace, screener string) (map[string]time.Time, error)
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
	Now          func() time.Time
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
	if configMap.Annotations == nil {
		configMap.Annotations = map[string]string{}
	}
	configMap.Annotations[SplitUpdatedAnnotation] = r.Now().UTC().Format(time.RFC3339Nano)
	if err := r.Writer.Update(ctx, configMap); err != nil {
		return fmt.Errorf("update ConfigMap %s: %w", r.ConfigMap, err)
	}
	return nil
}

func (r *Router) VerifyShare(ctx context.Context, version string, percent int) (bool, error) {
	configMap, doc, err := r.load(ctx)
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
	return r.loadedLastWrite(ctx, configMap, doc.screener.Name, shares)
}

// loadedLastWrite guards against a share that matches only because the old
// config happened to produce the same value.
func (r *Router) loadedLastWrite(ctx context.Context, configMap *corev1.ConfigMap, screener string,
	shares map[string]map[string]float64) (bool, error) {
	annotation, written := configMap.Annotations[SplitUpdatedAnnotation]
	if !written {
		return true, nil
	}
	writtenAt, err := time.Parse(time.RFC3339Nano, annotation)
	if err != nil {
		return false, fmt.Errorf("parse annotation %s: %w", SplitUpdatedAnnotation, err)
	}
	loadedAt, err := r.Gauges.ConfigLoadedAt(ctx, r.ConfigMap.Namespace, screener)
	if err != nil {
		return false, err
	}
	// The Endpoint Picker reports load times in whole seconds.
	writtenAt = writtenAt.Truncate(time.Second)
	for pod := range shares {
		if loadedAt[pod].Before(writtenAt) {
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
