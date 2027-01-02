package main

import (
	"errors"
	"flag"
	"fmt"
	"net/url"
	"os"
	"strings"

	"k8s.io/apimachinery/pkg/util/validation"
	"sigs.k8s.io/controller-runtime/pkg/log/zap"
)

type config struct {
	namespace      string
	prometheusURL  string
	profilesPath   string
	presetsPath    string
	metricsAddress string
	probeAddress   string
	leaderElection bool
	log            zap.Options
}

func parseFlags() config {
	var c config
	flag.StringVar(&c.namespace, "namespace", os.Getenv("POD_NAMESPACE"), "Namespace to watch.")
	flag.StringVar(&c.prometheusURL, "prometheus-url", "", "Prometheus base URL.")
	flag.StringVar(&c.profilesPath, "metrics-profiles", "", "File with the metrics profiles.")
	flag.StringVar(&c.presetsPath, "analysis-presets", "", "File with the analysis presets.")
	flag.StringVar(&c.metricsAddress, "metrics-bind-address", ":8080", "Metrics listen address.")
	flag.StringVar(&c.probeAddress, "health-probe-bind-address", ":8081", "Health probe listen address.")
	flag.BoolVar(&c.leaderElection, "leader-elect", true, "Elect a leader among replicas.")
	c.log.BindFlags(flag.CommandLine)
	flag.Parse()
	return c
}

func (c config) validate() error {
	return errors.Join(validateNamespace(c.namespace), validatePrometheusURL(c.prometheusURL),
		validatePath("--metrics-profiles", c.profilesPath), validatePath("--analysis-presets", c.presetsPath))
}

func validateNamespace(namespace string) error {
	if namespace == "" {
		return errors.New("--namespace is required")
	}
	if problems := validation.IsDNS1123Label(namespace); len(problems) > 0 {
		return fmt.Errorf("--namespace %q: %s", namespace, strings.Join(problems, "; "))
	}
	return nil
}

func validatePath(option, path string) error {
	if path == "" {
		return fmt.Errorf("%s is required", option)
	}
	return nil
}

func validatePrometheusURL(address string) error {
	if address == "" {
		return errors.New("--prometheus-url is required")
	}
	parsed, err := url.Parse(address)
	if err != nil {
		return fmt.Errorf("--prometheus-url: %w", err)
	}
	if parsed.Scheme != "http" && parsed.Scheme != "https" || parsed.Hostname() == "" {
		return fmt.Errorf("--prometheus-url %q must look like http://host:port", address)
	}
	return nil
}
