// Package integration runs the controller binary against a real Kubernetes API
// server, with simulated pods and Prometheus.
package integration

import (
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"testing"

	"sigs.k8s.io/controller-runtime/pkg/client"
	"sigs.k8s.io/controller-runtime/pkg/envtest"

	"llm-d-rollout/test/internal/testkube"
)

const kubernetesVersion = "1.37.0"

var (
	cluster *envtest.Environment
	admin   client.Client
	manager string
)

func TestMain(m *testing.M) {
	code, err := run(m)
	if err != nil {
		fmt.Fprintln(os.Stderr, err)
		code = 1
	}
	os.Exit(code)
}

func run(m *testing.M) (code int, err error) {
	directory, err := os.MkdirTemp("", "inference-canary-")
	if err != nil {
		return 0, err
	}
	defer os.RemoveAll(directory)
	manager = filepath.Join(directory, "manager")
	if output, err := exec.Command("go", "build", "-o", manager, "../../cmd/manager").CombinedOutput(); err != nil {
		return 0, fmt.Errorf("build manager: %w\n%s", err, output)
	}

	scheme, err := testkube.NewScheme()
	if err != nil {
		return 0, err
	}
	binaries, err := envtest.SetupEnvtestDefaultBinaryAssetsDirectory()
	if err != nil {
		return 0, err
	}
	cluster = &envtest.Environment{
		CRDDirectoryPaths:           []string{testkube.Chart + "/crds"},
		ErrorIfCRDPathMissing:       true,
		DownloadBinaryAssets:        true,
		DownloadBinaryAssetsVersion: "v" + kubernetesVersion,
		BinaryAssetsDirectory:       binaries,
	}
	config, err := cluster.Start()
	if err != nil {
		return 0, fmt.Errorf("start API server: %w", err)
	}
	defer func() { _ = cluster.Stop() }()
	if admin, err = client.New(config, client.Options{Scheme: scheme}); err != nil {
		return 0, err
	}
	return m.Run(), nil
}
