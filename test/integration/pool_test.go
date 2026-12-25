package integration

import (
	"context"
	"encoding/json"
	"fmt"
	"math"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/prometheus/common/model"
	"go.yaml.in/yaml/v3"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	apierrors "k8s.io/apimachinery/pkg/api/errors"
	metav1 "k8s.io/apimachinery/pkg/apis/meta/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"llm-d-rollout/test/internal/testkube"
)

const eppConfig = `plugins:
  - type: disaggregatedset-rollout-screener
    parameters:
      scope:
        labelSelector: app=sim
      revisionGating:
        mode: max-role
        requiredRoles: [worker]
        revisionLabelKey: revision
`

// pool stands in for the kubelet, the Deployment controller, the Endpoint
// Picker, and Prometheus in one namespace.
type pool struct {
	testkube.Namespace
	metrics *httptest.Server
	// canaryITL holds the bits of the p95 inter-token latency of version 2.
	canaryITL atomic.Uint64
}

func newPool(t *testing.T, namespace string) *pool {
	t.Helper()
	p := &pool{Namespace: testkube.NewNamespace(t, admin, namespace)}
	p.setCanaryITL(0.01)
	p.Create(&corev1.ConfigMap{ObjectMeta: metav1.ObjectMeta{Name: "router-epp"}, Data: map[string]string{"default-plugins.yaml": eppConfig}})
	p.Create(newDeployment("1", 2))
	p.Create(newDeployment("2", 0))

	p.metrics = httptest.NewServer(http.HandlerFunc(p.query))
	ctx, stop := context.WithCancel(context.Background())
	done := make(chan struct{})
	go func() {
		defer close(done)
		p.runPods(ctx)
	}()
	t.Cleanup(func() {
		stop()
		<-done
		p.metrics.Close()
	})
	return p
}

func newDeployment(version string, replicas int32) *appsv1.Deployment {
	labels := map[string]string{"app": "sim", "role": "worker", "revision": version, "track": "pending"}
	return &appsv1.Deployment{
		ObjectMeta: metav1.ObjectMeta{Name: "v" + version},
		Spec: appsv1.DeploymentSpec{
			Replicas: &replicas,
			Selector: &metav1.LabelSelector{MatchLabels: map[string]string{"app": "sim", "revision": version}},
			Template: corev1.PodTemplateSpec{
				ObjectMeta: metav1.ObjectMeta{Labels: labels},
				Spec:       corev1.PodSpec{Containers: []corev1.Container{{Name: "sim", Image: "sim"}}},
			},
		},
	}
}

func (p *pool) setCanaryITL(seconds float64) {
	p.canaryITL.Store(math.Float64bits(seconds))
}

func (p *pool) runPods(ctx context.Context) {
	for ctx.Err() == nil {
		if err := p.reconcilePods(ctx); err != nil && ctx.Err() == nil && !apierrors.IsConflict(err) && !apierrors.IsNotFound(err) {
			p.T.Errorf("simulate pods: %v", err)
			return
		}
		select {
		case <-ctx.Done():
		case <-time.After(100 * time.Millisecond):
		}
	}
}

func (p *pool) reconcilePods(ctx context.Context) error {
	var deployments appsv1.DeploymentList
	if err := admin.List(ctx, &deployments, client.InNamespace(p.Name)); err != nil {
		return err
	}
	for _, deployment := range deployments.Items {
		var pods corev1.PodList
		if err := admin.List(ctx, &pods, client.InNamespace(p.Name), client.MatchingLabels(deployment.Spec.Selector.MatchLabels)); err != nil {
			return err
		}
		for i := len(pods.Items); i < int(*deployment.Spec.Replicas); i++ {
			if err := p.startPod(ctx, deployment); err != nil {
				return err
			}
		}
		for i := int(*deployment.Spec.Replicas); i < len(pods.Items); i++ {
			if err := admin.Delete(ctx, &pods.Items[i], client.GracePeriodSeconds(0)); err != nil {
				return err
			}
		}
	}
	return nil
}

func (p *pool) startPod(ctx context.Context, deployment appsv1.Deployment) error {
	pod := &corev1.Pod{
		ObjectMeta: metav1.ObjectMeta{
			Namespace: p.Name, GenerateName: deployment.Name + "-", Labels: deployment.Spec.Template.Labels,
		},
		Spec: deployment.Spec.Template.Spec,
	}
	if err := admin.Create(ctx, pod); err != nil {
		return err
	}
	original := pod.DeepCopy()
	pod.Status.Conditions = []corev1.PodCondition{{Type: corev1.PodReady, Status: corev1.ConditionTrue}}
	return admin.Status().Patch(ctx, pod, client.MergeFrom(original))
}

// shares applies the screener's rule: listed classes get their percent, the
// rest of the traffic is split over the other Ready pods.
func (p *pool) shares(ctx context.Context) (map[string]float64, error) {
	percent, err := p.percent(ctx)
	if err != nil {
		return nil, err
	}
	var pods corev1.PodList
	if err := admin.List(ctx, &pods, client.InNamespace(p.Name), client.MatchingLabels{"app": "sim"}); err != nil {
		return nil, err
	}
	perClass, unlisted, pinned := map[string]float64{}, 0.0, 0.0
	for _, pod := range pods.Items {
		class := pod.Labels["track"]
		if perClass[class] == 0 {
			pinned += percent[class] / 100
		}
		perClass[class]++
		if _, listed := percent[class]; !listed {
			unlisted++
		}
	}
	shares := map[string]float64{}
	for _, pod := range pods.Items {
		class := pod.Labels["track"]
		if value, listed := percent[class]; listed {
			shares[pod.Labels["revision"]] += value / 100 / perClass[class]
		} else {
			shares[pod.Labels["revision"]] += (1 - pinned) / unlisted
		}
	}
	return shares, nil
}

func (p *pool) percent(ctx context.Context) (map[string]float64, error) {
	var configMap corev1.ConfigMap
	if err := admin.Get(ctx, client.ObjectKey{Namespace: p.Name, Name: "router-epp"}, &configMap); err != nil {
		return nil, err
	}
	var config struct {
		Plugins []struct {
			Parameters struct {
				RevisionGating struct {
					TrafficSplit struct {
						Percent map[string]float64 `yaml:"percent"`
					} `yaml:"trafficSplit"`
				} `yaml:"revisionGating"`
			} `yaml:"parameters"`
		} `yaml:"plugins"`
	}
	if err := yaml.Unmarshal([]byte(configMap.Data["default-plugins.yaml"]), &config); err != nil {
		return nil, err
	}
	return config.Plugins[0].Parameters.RevisionGating.TrafficSplit.Percent, nil
}

func (p *pool) query(response http.ResponseWriter, request *http.Request) {
	result, err := p.answer(request.Context(), request.FormValue("query"))
	if err != nil {
		http.Error(response, err.Error(), http.StatusInternalServerError)
		return
	}
	response.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(response).Encode(map[string]any{
		"status": "success", "data": map[string]any{"resultType": "vector", "result": result},
	})
}

func (p *pool) answer(ctx context.Context, query string) (model.Vector, error) {
	shares, err := p.shares(ctx)
	if err != nil {
		return nil, err
	}
	canary := strings.Contains(query, `revision="2"`) || strings.Contains(query, "v2-")
	requests := 1000 * shares["1"]
	if canary {
		requests = 1000 * shares["2"]
	}
	has := func(metric string) bool { return strings.Contains(query, metric) }
	switch {
	case has("last_reload_success"), has("process_start_time"):
		return value(float64(time.Now().Unix())), nil
	case has("revision_gating_share"):
		result := model.Vector{}
		for version, share := range shares {
			result = append(result, &model.Sample{
				Metric: model.Metric{"pod": "epp", "revision": model.LabelValue(version)}, Value: model.SampleValue(share), Timestamp: model.Now(),
			})
		}
		return result, nil
	case has("revision_selection_total"), has("request_success_total"), has("prefix_cache_queries_total"):
		return value(requests), nil
	case has("prefix_cache_hits_total"):
		return value(0.9 * requests), nil
	case has("inter_token_latency") && canary:
		return value(math.Float64frombits(p.canaryITL.Load())), nil
	case has("inter_token_latency"):
		return value(0.01), nil
	case has("time_to_first_token"):
		return value(0.05), nil
	case has("revision_overflow_total"):
		return model.Vector{}, nil
	default:
		return nil, fmt.Errorf("unexpected query %s", query)
	}
}

func value(number float64) model.Vector {
	return model.Vector{{Metric: model.Metric{"pod": "epp"}, Value: model.SampleValue(number), Timestamp: model.Now()}}
}
