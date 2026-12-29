//go:build e2e

// Package e2e runs rollouts on a k3s cluster with the Endpoint Picker, the
// model-server simulator, and Prometheus.
package e2e

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"testing"

	specs "github.com/opencontainers/image-spec/specs-go/v1"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/modules/k3s"
	"k8s.io/client-go/rest"
	"k8s.io/client-go/tools/clientcmd"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"llm-d-rollout/test/internal/testkube"
)

const (
	k3sImage        = "rancher/k3s:v1.34.1-k3s1"
	simulatorImage  = "ghcr.io/llm-d/llm-d-inference-sim:v1.1.0"
	prometheusImage = "prom/prometheus:v3.17.0"
	envoyImage      = "envoyproxy/envoy:distroless-v1.40.2"
)

var (
	eppImage        = os.Getenv("EPP_IMAGE")
	controllerImage = cmp.Or(os.Getenv("IMAGE"), "inference-canary:dev")

	cluster        *k3s.K3sContainer
	kube           client.Client
	kubeconfigPath string
	apiServer      *http.Client
	apiURL         string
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
	if eppImage == "" {
		return 0, errors.New("EPP_IMAGE is required")
	}
	ctx := context.Background()
	images := []string{controllerImage, eppImage, simulatorImage, prometheusImage, envoyImage}
	for _, image := range images {
		if err := ensureLocal(image); err != nil {
			return 0, err
		}
	}
	cluster, err = k3s.Run(ctx, k3sImage, testcontainers.WithCmdArgs(
		"--disable=metrics-server",
		"--kubelet-arg=sync-frequency=10s",
		"--kubelet-arg=max-pods=200",
	))
	defer func() { _ = testcontainers.TerminateContainer(cluster) }()
	if err != nil {
		return 0, err
	}
	platform := testcontainers.SaveDockerImageWithPlatforms(specs.Platform{OS: "linux", Architecture: runtime.GOARCH})
	if err := cluster.LoadImagesWithOpts(ctx, images, platform); err != nil {
		return 0, err
	}
	kubeconfig, err := cluster.GetKubeConfig(ctx)
	if err != nil {
		return 0, err
	}
	directory, err := os.MkdirTemp("", "llm-d-rollout-e2e-")
	if err != nil {
		return 0, err
	}
	defer os.RemoveAll(directory)
	kubeconfigPath = filepath.Join(directory, "kubeconfig")
	if err := os.WriteFile(kubeconfigPath, kubeconfig, 0o600); err != nil {
		return 0, err
	}
	config, err := clientcmd.RESTConfigFromKubeConfig(kubeconfig)
	if err != nil {
		return 0, err
	}
	if err := connect(config); err != nil {
		return 0, err
	}
	return m.Run(), nil
}

func ensureLocal(image string) error {
	if exec.Command("docker", "image", "inspect", image).Run() == nil {
		return nil
	}
	if output, err := exec.Command("docker", "pull", "--quiet", image).CombinedOutput(); err != nil {
		return fmt.Errorf("pull %s: %w\n%s", image, err, output)
	}
	return nil
}

func connect(config *rest.Config) error {
	scheme, err := testkube.NewScheme()
	if err != nil {
		return err
	}
	if kube, err = client.New(config, client.Options{Scheme: scheme}); err != nil {
		return err
	}
	apiServer, err = rest.HTTPClientFor(config)
	apiURL = config.Host
	return err
}
