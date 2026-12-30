package prom

import (
	"errors"
	"fmt"
	"os"
	"slices"
	"strings"
	"text/template"
	"time"

	"go.yaml.in/yaml/v3"
)

const (
	Requests  = "requests"
	ErrorRate = "errorRate"
	HitRate   = "hitRate"
	ITLP95    = "itlP95"
	TTFTP50   = "ttftP50"
	TTFTP95   = "ttftP95"
	TTFTP99   = "ttftP99"
)

var signals = []string{Requests, ErrorRate, HitRate, ITLP95, TTFTP50, TTFTP95, TTFTP99}

var quantiles = map[string]float64{ITLP95: 0.95, TTFTP50: 0.5, TTFTP95: 0.95, TTFTP99: 0.99}

// Profile holds a PromQL template for each signal of a model server. Only
// HitRate may be missing.
type Profile map[string]*template.Template

type Profiles map[string]Profile

func LoadProfiles(path string) (Profiles, error) {
	content, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("read metrics profiles: %w", err)
	}
	return ParseProfiles(content)
}

func ParseProfiles(content []byte) (Profiles, error) {
	var definitions map[string]map[string]string
	if err := yaml.Unmarshal(content, &definitions); err != nil {
		return nil, fmt.Errorf("parse metrics profiles: %w", err)
	}
	profiles := Profiles{}
	var problems []error
	for name, queries := range definitions {
		profile, err := newProfile(queries)
		if err != nil {
			problems = append(problems, fmt.Errorf("metrics profile %s: %w", name, err))
		}
		profiles[name] = profile
	}
	return profiles, errors.Join(problems...)
}

func newProfile(queries map[string]string) (Profile, error) {
	var problems []error
	for signal := range queries {
		if !slices.Contains(signals, signal) {
			problems = append(problems, fmt.Errorf("unknown signal %s", signal))
		}
	}
	profile := Profile{}
	for _, signal := range signals {
		if queries[signal] == "" {
			if signal != HitRate {
				problems = append(problems, fmt.Errorf("signal %s is required", signal))
			}
			continue
		}
		if err := profile.define(signal, queries[signal]); err != nil {
			problems = append(problems, err)
		}
	}
	return profile, errors.Join(problems...)
}

// define renders the query once, because only that finds unknown variables.
func (p Profile) define(signal, query string) error {
	parsed, err := template.New(signal).Option("missingkey=error").Parse(query)
	if err != nil {
		return fmt.Errorf("parse signal %s: %w", signal, err)
	}
	p[signal] = parsed
	_, err = p.Render(signal, "namespace", []string{"pod"}, time.Minute)
	return err
}

func (p Profile) Defines(signal string) bool {
	return p[signal] != nil
}

func (p Profile) Render(signal, namespace string, pods []string, window time.Duration) (string, error) {
	values := map[string]any{"Namespace": namespace, "Pods": podsRegex(pods), "Window": promDuration(window)}
	if quantile, ok := quantiles[signal]; ok {
		values["Quantile"] = quantile
	}
	var query strings.Builder
	if err := p[signal].Execute(&query, values); err != nil {
		return "", fmt.Errorf("render signal %s: %w", signal, err)
	}
	return query.String(), nil
}

// podsRegex needs no backslash, which a quoted PromQL string would have to
// escape. The dot is the only special character a pod name can have.
func podsRegex(pods []string) string {
	return strings.ReplaceAll(strings.Join(pods, "|"), ".", "[.]")
}
