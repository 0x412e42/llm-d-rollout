package main

import (
	"errors"
	"fmt"
	"time"

	promapi "github.com/prometheus/client_golang/api"
	promv1 "github.com/prometheus/client_golang/api/prometheus/v1"
	"k8s.io/apimachinery/pkg/runtime"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/healthz"
	"sigs.k8s.io/controller-runtime/pkg/metrics/server"

	"llm-d-rollout/api/v1alpha1"
	"llm-d-rollout/internal/adapter/prom"
	"llm-d-rollout/internal/controller"
)

func newManager(config config) (ctrl.Manager, error) {
	kubeConfig, err := ctrl.GetConfig()
	if err != nil {
		return nil, fmt.Errorf("load kubeconfig: %w", err)
	}
	scheme := runtime.NewScheme()
	if err := errors.Join(clientgoscheme.AddToScheme(scheme), v1alpha1.AddToScheme(scheme)); err != nil {
		return nil, fmt.Errorf("register API types: %w", err)
	}
	mgr, err := ctrl.NewManager(kubeConfig, ctrl.Options{
		Scheme:                  scheme,
		Cache:                   cache.Options{DefaultNamespaces: map[string]cache.Config{config.namespace: {}}},
		Metrics:                 server.Options{BindAddress: config.metricsAddress},
		HealthProbeBindAddress:  config.probeAddress,
		LeaderElection:          config.leaderElection,
		LeaderElectionID:        "inference-canary.rollout.llm-d.ai",
		LeaderElectionNamespace: config.namespace,
		// The process exits right after the manager stops, so the lease can be
		// handed over at once.
		LeaderElectionReleaseOnCancel: true,
	})
	if err != nil {
		return nil, fmt.Errorf("create manager: %w", err)
	}
	return mgr, errors.Join(
		mgr.AddHealthzCheck("ping", healthz.Ping),
		mgr.AddReadyzCheck("ping", healthz.Ping),
	)
}

func newReconciler(mgr ctrl.Manager, config config) (*controller.Reconciler, error) {
	profiles, err := prom.LoadProfiles(config.profilesPath)
	if err != nil {
		return nil, err
	}
	presets, err := controller.LoadPresets(config.presetsPath, profiles)
	if err != nil {
		return nil, err
	}
	prometheus, err := promapi.NewClient(promapi.Config{Address: config.prometheusURL})
	if err != nil {
		return nil, fmt.Errorf("create Prometheus client: %w", err)
	}
	return &controller.Reconciler{
		Client:     mgr.GetClient(),
		Uncached:   mgr.GetAPIReader(),
		Prometheus: prom.Client{API: promv1.NewAPI(prometheus), Now: time.Now},
		Profiles:   profiles,
		Presets:    presets,
		Recorder:   mgr.GetEventRecorder("inference-canary"),
		Now:        time.Now,
	}, nil
}
