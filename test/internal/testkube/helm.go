package testkube

import (
	"errors"
	"os/exec"
	"testing"
)

const (
	helm = "helm.sh/helm/v4/cmd/helm@v4.3.0"

	Release = "inference-canary"
	Chart   = "../../config/charts/llm-d-rollout"
)

func Helm(t *testing.T, arguments ...string) string {
	t.Helper()
	output, err := exec.Command("go", append([]string{"run", helm}, arguments...)...).Output()
	if exit := (*exec.ExitError)(nil); errors.As(err, &exit) {
		t.Fatalf("helm %s: %v\n%s", arguments[0], err, exit.Stderr)
	}
	if err != nil {
		t.Fatal(err)
	}
	return string(output)
}
