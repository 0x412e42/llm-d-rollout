package testkube

import (
	"errors"
	"fmt"
	"os/exec"
	"testing"

	"go.yaml.in/yaml/v3"
)

const (
	helm = "helm.sh/helm/v4/cmd/helm@v4.3.0"

	Release     = "inference-canary"
	Chart       = "../../config/charts/llm-d-rollout"
	SampleModel = "../../config/charts/sample-model"
)

// Template renders the chart with its required values set.
func Template(t *testing.T, arguments ...string) string {
	t.Helper()
	return Helm(t, append([]string{"template", Release, Chart,
		"--set=eppConfigMaps={router-epp},prometheusURL=http://prometheus"}, arguments...)...)
}

// AnalysisFiles returns the files the chart gives the controller.
func AnalysisFiles(t *testing.T, arguments ...string) (profiles, presets []byte) {
	t.Helper()
	manifest := Template(t, append(arguments, "--show-only=templates/analysis.yaml")...)
	var configMap struct{ Data map[string]string }
	if err := yaml.Unmarshal([]byte(manifest), &configMap); err != nil {
		t.Fatal(err)
	}
	return []byte(configMap.Data["metrics-profiles.yaml"]), []byte(configMap.Data["analysis-presets.yaml"])
}

func Helm(t *testing.T, arguments ...string) string {
	t.Helper()
	output, err := TryHelm(arguments...)
	if err != nil {
		t.Fatal(err)
	}
	return output
}

func TryHelm(arguments ...string) (string, error) {
	output, err := exec.Command("go", append([]string{"run", helm}, arguments...)...).Output()
	if exit := (*exec.ExitError)(nil); errors.As(err, &exit) {
		return "", fmt.Errorf("helm %s: %w\n%s", arguments[0], err, exit.Stderr)
	}
	return string(output), err
}
