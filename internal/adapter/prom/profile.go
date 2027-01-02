package prom

import (
	"errors"
	"fmt"
	"maps"
	"os"
	"slices"
	"strings"
	"text/template"
	"time"

	"go.yaml.in/yaml/v3"

	"llm-d-rollout/internal/rollout"
)

const (
	Requests  = "requests"
	ErrorRate = "errorRate"
	HitRate   = "hitRate"
)

var (
	requests  = rollout.Signal{Name: Requests}
	errorRate = rollout.Signal{Name: ErrorRate}
	hitRate   = rollout.Signal{Name: HitRate}
)

// Profile holds the query of each signal of a model server. Only Requests is
// required.
type Profile map[string]query

type query struct {
	*template.Template
	usesQuantile bool
}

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
	profile := Profile{}
	var problems []error
	for _, signal := range slices.Sorted(maps.Keys(queries)) {
		if queries[signal] == "" {
			continue
		}
		parsed, err := parseQuery(signal, queries[signal])
		if err != nil {
			problems = append(problems, err)
			continue
		}
		profile[signal] = parsed
	}
	if queries[Requests] == "" {
		problems = append(problems, fmt.Errorf("signal %s is required", Requests))
	}
	for _, signal := range []string{Requests, HitRate} {
		if profile[signal].usesQuantile {
			problems = append(problems, fmt.Errorf("signal %s must not use {{.Quantile}}", signal))
		}
	}
	return profile, errors.Join(problems...)
}

// parseQuery renders the query, because only that finds unknown variables.
func parseQuery(signal, text string) (query, error) {
	parsed, err := template.New(signal).Option("missingkey=error").Parse(text)
	if err != nil {
		return query{}, fmt.Errorf("parse signal %s: %w", signal, err)
	}
	q := query{Template: parsed}
	if _, err := q.render(rollout.Signal{Name: signal}, "namespace", []string{"pod"}, time.Minute); err == nil {
		return q, nil
	}
	q.usesQuantile = true
	_, err = q.render(rollout.Signal{Name: signal, Quantile: 0.5}, "namespace", []string{"pod"}, time.Minute)
	return q, err
}

func (p Profile) Defines(signal string) bool {
	return p[signal].Template != nil
}

// Signals tells for each signal whether its query needs a quantile.
func (p Profile) Signals() map[string]bool {
	signals := map[string]bool{}
	for name, query := range p {
		signals[name] = query.usesQuantile
	}
	return signals
}

func (p Profile) Render(signal rollout.Signal, namespace string, pods []string, window time.Duration) (string, error) {
	return p[signal.Name].render(signal, namespace, pods, window)
}

func (q query) render(signal rollout.Signal, namespace string, pods []string, window time.Duration) (string, error) {
	values := map[string]any{"Namespace": namespace, "Pods": podsRegex(pods), "Window": promDuration(window)}
	if signal.Quantile != 0 {
		values["Quantile"] = signal.Quantile
	}
	var text strings.Builder
	if err := q.Execute(&text, values); err != nil {
		return "", fmt.Errorf("render signal %s: %w", signal, err)
	}
	return text.String(), nil
}

// podsRegex needs no backslash, which a quoted PromQL string would have to
// escape. The dot is the only special character a pod name can have.
func podsRegex(pods []string) string {
	return strings.ReplaceAll(strings.Join(pods, "|"), ".", "[.]")
}
