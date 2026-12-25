package main

import (
	"strings"
	"testing"
)

func TestValidate(t *testing.T) {
	const namespace, prometheus = "inference", "http://prometheus.monitoring.svc:9090"
	tests := map[string]struct {
		config config
		want   []string
	}{
		"valid":                 {config{namespace: namespace, prometheusURL: prometheus}, nil},
		"https_with_path":       {config{namespace: namespace, prometheusURL: "https://metrics.example.com/prometheus"}, nil},
		"everything_missing":    {config{}, []string{"--namespace is required", "--prometheus-url is required"}},
		"invalid_namespace":     {config{namespace: "Not_Valid", prometheusURL: prometheus}, []string{"--namespace"}},
		"url_without_scheme":    {config{namespace: namespace, prometheusURL: "localhost:9090"}, []string{"must look like"}},
		"url_without_host":      {config{namespace: namespace, prometheusURL: "http://:9090"}, []string{"must look like"}},
		"url_with_other_scheme": {config{namespace: namespace, prometheusURL: "ftp://prometheus"}, []string{"must look like"}},
		"malformed_url":         {config{namespace: namespace, prometheusURL: "http://host:port"}, []string{"--prometheus-url"}},
	}
	for name, test := range tests {
		t.Run(name, func(t *testing.T) {
			err := test.config.validate()
			if (err != nil) != (len(test.want) > 0) {
				t.Fatalf("validate() = %v, want errors %q", err, test.want)
			}
			for _, want := range test.want {
				if !strings.Contains(err.Error(), want) {
					t.Errorf("validate() = %v, want %q", err, want)
				}
			}
		})
	}
}
