package main

import (
	"errors"
	"flag"
	"os"

	"sigs.k8s.io/controller-runtime/pkg/log/zap"
)

type config struct {
	namespace      string
	prometheusURL  string
	metricsAddress string
	probeAddress   string
	leaderElection bool
	log            zap.Options
}

func parseFlags() config {
	var c config
	flag.StringVar(&c.namespace, "namespace", os.Getenv("POD_NAMESPACE"), "Namespace to watch.")
	flag.StringVar(&c.prometheusURL, "prometheus-url", "", "Prometheus base URL.")
	flag.StringVar(&c.metricsAddress, "metrics-bind-address", ":8080", "Metrics listen address.")
	flag.StringVar(&c.probeAddress, "health-probe-bind-address", ":8081", "Health probe listen address.")
	flag.BoolVar(&c.leaderElection, "leader-elect", true, "Elect a leader among replicas.")
	c.log.BindFlags(flag.CommandLine)
	flag.Parse()
	return c
}

func (c config) validate() error {
	if c.namespace == "" {
		return errors.New("--namespace is required")
	}
	if c.prometheusURL == "" {
		return errors.New("--prometheus-url is required")
	}
	return nil
}
