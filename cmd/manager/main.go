package main

import (
	"errors"
	"flag"
	"os"
	"time"

	promapi "github.com/prometheus/client_golang/api"
	promv1 "github.com/prometheus/client_golang/api/prometheus/v1"
	"k8s.io/apimachinery/pkg/runtime"
	clientgoscheme "k8s.io/client-go/kubernetes/scheme"
	ctrl "sigs.k8s.io/controller-runtime"
	"sigs.k8s.io/controller-runtime/pkg/cache"
	"sigs.k8s.io/controller-runtime/pkg/healthz"
	"sigs.k8s.io/controller-runtime/pkg/log/zap"
	"sigs.k8s.io/controller-runtime/pkg/metrics/server"

	"llm-d-rollout/api/v1alpha1"
	"llm-d-rollout/internal/adapter/prom"
	"llm-d-rollout/internal/controller"
)

func main() {
	namespace := flag.String("namespace", os.Getenv("POD_NAMESPACE"), "Namespace to watch.")
	prometheusURL := flag.String("prometheus-url", "", "Prometheus base URL.")
	metricsAddress := flag.String("metrics-bind-address", ":8080", "Metrics listen address.")
	probeAddress := flag.String("health-probe-bind-address", ":8081", "Health probe listen address.")
	leaderElection := flag.Bool("leader-elect", true, "Elect a leader among replicas.")
	logOptions := zap.Options{}
	logOptions.BindFlags(flag.CommandLine)
	flag.Parse()
	ctrl.SetLogger(zap.New(zap.UseFlagOptions(&logOptions)))

	if err := run(*namespace, *prometheusURL, *metricsAddress, *probeAddress, *leaderElection); err != nil {
		ctrl.Log.Error(err, "manager failed")
		os.Exit(1)
	}
}

func run(namespace, prometheusURL, metricsAddress, probeAddress string, leaderElection bool) error {
	if namespace == "" {
		return errors.New("--namespace is required")
	}
	if prometheusURL == "" {
		return errors.New("--prometheus-url is required")
	}
	prometheus, err := promapi.NewClient(promapi.Config{Address: prometheusURL})
	if err != nil {
		return err
	}
	scheme := runtime.NewScheme()
	if err := errors.Join(clientgoscheme.AddToScheme(scheme), v1alpha1.AddToScheme(scheme)); err != nil {
		return err
	}
	mgr, err := ctrl.NewManager(ctrl.GetConfigOrDie(), ctrl.Options{
		Scheme:                 scheme,
		Cache:                  cache.Options{DefaultNamespaces: map[string]cache.Config{namespace: {}}},
		Metrics:                server.Options{BindAddress: metricsAddress},
		HealthProbeBindAddress: probeAddress,
		LeaderElection:         leaderElection,
		LeaderElectionID:       "inference-canary.rollout.llm-d.ai",
		// The process exits right after the manager stops, so the lease can be
		// handed over at once.
		LeaderElectionReleaseOnCancel: true,
	})
	if err != nil {
		return err
	}
	reconciler := &controller.Reconciler{
		Client:     mgr.GetClient(),
		Uncached:   mgr.GetAPIReader(),
		Prometheus: prom.Client{API: promv1.NewAPI(prometheus), Now: time.Now},
		Recorder:   mgr.GetEventRecorder("inference-canary"),
		Now:        time.Now,
	}
	if err := errors.Join(
		reconciler.SetupWithManager(mgr),
		mgr.AddHealthzCheck("ping", healthz.Ping),
		mgr.AddReadyzCheck("ping", healthz.Ping),
	); err != nil {
		return err
	}
	return mgr.Start(ctrl.SetupSignalHandler())
}
