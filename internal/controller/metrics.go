package controller

import (
	"github.com/prometheus/client_golang/prometheus"
	"k8s.io/apimachinery/pkg/types"
	"sigs.k8s.io/controller-runtime/pkg/metrics"

	"llm-d-rollout/internal/rollout"
)

var (
	decisionsTotal = prometheus.NewCounterVec(prometheus.CounterOpts{
		Name: "inference_canary_decisions_total",
		Help: "Rollout decisions by reason.",
	}, []string{"namespace", "name", "reason"})

	phaseGauge = prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Name: "inference_canary_phase",
		Help: "1 for the current rollout phase, 0 for the others.",
	}, []string{"namespace", "name", "phase"})

	percentGauge = prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Name: "inference_canary_applied_percent",
		Help: "Percent of traffic set for the canary.",
	}, []string{"namespace", "name"})

	unlabeledPodsGauge = prometheus.NewGaugeVec(prometheus.GaugeOpts{
		Name: "inference_canary_unlabeled_pods",
		Help: "Pods in the screener scope that belong to no active version.",
	}, []string{"namespace", "name"})
)

func init() {
	metrics.Registry.MustRegister(decisionsTotal, phaseGauge, percentGauge, unlabeledPodsGauge)
}

func recordOutcome(key types.NamespacedName, outcome rollout.Outcome) {
	for _, event := range outcome.Events {
		decisionsTotal.WithLabelValues(key.Namespace, key.Name, event.Reason).Inc()
	}
	for _, phase := range rollout.Phases {
		value := 0.0
		if phase == outcome.State.Phase {
			value = 1
		}
		phaseGauge.WithLabelValues(key.Namespace, key.Name, string(phase)).Set(value)
	}
	percentGauge.WithLabelValues(key.Namespace, key.Name).Set(float64(outcome.State.AppliedPercent))
	unlabeledPodsGauge.WithLabelValues(key.Namespace, key.Name).Set(float64(outcome.UnlabeledPods))
}

func forgetMetrics(key types.NamespacedName) {
	labels := prometheus.Labels{"namespace": key.Namespace, "name": key.Name}
	decisionsTotal.DeletePartialMatch(labels)
	phaseGauge.DeletePartialMatch(labels)
	percentGauge.DeletePartialMatch(labels)
	unlabeledPodsGauge.DeletePartialMatch(labels)
}
