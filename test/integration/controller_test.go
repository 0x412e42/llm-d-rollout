package integration

import (
	"bytes"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"testing"

	"sigs.k8s.io/controller-runtime/pkg/envtest"

	"llm-d-rollout/test/internal/testkube"
)

// controller is a manager process that runs with the permissions of the chart.
type controller struct {
	t          *testing.T
	pool       *pool
	kubeconfig string
	profiles   string
	presets    string
	logs       *safeBuffer
	command    *exec.Cmd
}

func startController(t *testing.T, p *pool) *controller {
	t.Helper()
	p.CreateAll(testkube.Template(t, "--namespace="+p.Name, "--set=protectDeployments=true",
		"--show-only=templates/rbac.yaml", "--show-only=templates/protection.yaml"))
	user, err := addUser("system:serviceaccount:" + p.Name + ":" + testkube.Release)
	if err != nil {
		t.Fatal(err)
	}
	content, err := user.KubeConfig()
	if err != nil {
		t.Fatal(err)
	}
	directory := t.TempDir()
	c := &controller{
		t: t, pool: p, logs: &safeBuffer{}, kubeconfig: filepath.Join(directory, "kubeconfig"),
		profiles: filepath.Join(directory, "profiles"), presets: filepath.Join(directory, "presets"),
	}
	profiles, presets := testkube.AnalysisFiles(t)
	for path, content := range map[string][]byte{c.kubeconfig: content, c.profiles: profiles, c.presets: presets} {
		if err := os.WriteFile(path, content, 0o600); err != nil {
			t.Fatal(err)
		}
	}
	c.start()
	t.Cleanup(func() {
		c.kill()
		if logs := c.logs.String(); strings.Contains(logs, "forbidden") {
			t.Error("the controller lacks a permission")
		}
		if t.Failed() {
			t.Log(c.logs.String())
		}
	})
	return c
}

var addUserMutex sync.Mutex

// addUser serializes envtest's AddUser, which is not safe for concurrent use.
func addUser(name string) (*envtest.AuthenticatedUser, error) {
	addUserMutex.Lock()
	defer addUserMutex.Unlock()
	return cluster.AddUser(envtest.User{Name: name}, nil)
}

func (c *controller) start() {
	c.t.Helper()
	c.command = exec.Command(manager, "--namespace="+c.pool.Name, "--prometheus-url="+c.pool.metrics.URL, "--metrics-profiles="+c.profiles,
		"--analysis-presets="+c.presets, "--metrics-bind-address=0", "--health-probe-bind-address=0")
	c.command.Env = append(os.Environ(), "KUBECONFIG="+c.kubeconfig)
	c.command.Stdout, c.command.Stderr = c.logs, c.logs
	if err := c.command.Start(); err != nil {
		c.t.Fatal(err)
	}
}

// kill gives the controller no chance to finish work or release its lease.
func (c *controller) kill() {
	_ = c.command.Process.Kill()
	_ = c.command.Wait()
}

type safeBuffer struct {
	mutex  sync.Mutex
	buffer bytes.Buffer
}

func (b *safeBuffer) Write(content []byte) (int, error) {
	b.mutex.Lock()
	defer b.mutex.Unlock()
	return b.buffer.Write(content)
}

func (b *safeBuffer) String() string {
	b.mutex.Lock()
	defer b.mutex.Unlock()
	return b.buffer.String()
}
