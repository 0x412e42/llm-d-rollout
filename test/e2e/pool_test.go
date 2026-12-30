//go:build e2e

package e2e

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	dto "github.com/prometheus/client_model/go"
	"github.com/prometheus/common/expfmt"
	"github.com/prometheus/common/model"
	"go.yaml.in/yaml/v3"
	appsv1 "k8s.io/api/apps/v1"
	corev1 "k8s.io/api/core/v1"
	eventsv1 "k8s.io/api/events/v1"
	"sigs.k8s.io/controller-runtime/pkg/client"

	"llm-d-rollout/test/internal/testkube"
)

const routerConfigKey = "default-plugins.yaml"

// A document of the load takes 76 cache blocks.
const (
	ampleCache = "65536"
	// tightCache holds 13 documents. The canary gets 8 at 20% and 20 at 50%, which
	// two of 4 pods can share but one of 2 cannot hold.
	tightCache = "1024"
)

// evenTenants gives the canary 8 of the 40 tenants at 20% and 20 at 50%.
const evenTenants = "t"

type workload struct {
	replicas    int32
	canaryCache string
	// turns per chat. Later turns hit the cache even if it is small.
	turns int
	// tenantPrefix decides which tenants the canary gets: the router hashes their
	// names to choose a version.
	tenantPrefix string
	// stableReadyDelay is how long a stable pod takes to become Ready.
	stableReadyDelay time.Duration
}

type pool struct {
	testkube.Namespace
	load *load
}

func newPool(t *testing.T, namespace string, w workload) *pool {
	t.Helper()
	p := &pool{Namespace: testkube.NewNamespace(t, kube, namespace)}
	t.Cleanup(p.dumpOnFailure)

	replicas := strconv.Itoa(int(w.replicas))
	p.installController()
	p.CreateFromFile("testdata/router.yaml", "e2e-namespace", namespace, "e2e/epp-image:placeholder", eppImage)
	p.CreateFromFile("testdata/sim.yaml", "VERSION", "v1", "REPLICAS", replicas, "CACHE_BLOCKS", ampleCache,
		"READY_DELAY", strconv.Itoa(int(w.stableReadyDelay.Seconds())))
	p.CreateFromFile("testdata/sim.yaml", "VERSION", "v2", "REPLICAS", "0", "CACHE_BLOCKS", w.canaryCache, "READY_DELAY", "0")
	p.CreateFromFile("testdata/stray.yaml")
	p.CreateFromFile("testdata/canary.yaml", "REPLICAS", replicas)
	for _, name := range []string{"sim-v1", "router-epp", testkube.Release} {
		p.waitForDeployment(name)
	}
	p.WaitForPhase(time.Minute, "Stable")

	p.load = startLoad(t, p.proxyURL("services", "router-epp:8081", "/v1/chat/completions"), p.affinityHeader(), w)
	testkube.WaitFor(t, time.Minute, func() error {
		if served := p.load.served("v1"); served < 500 {
			return fmt.Errorf("version v1 served %d requests, errors: %v", served, p.load.failures())
		}
		return nil
	})
	return p
}

func (p *pool) installController() {
	p.T.Helper()
	tag := strings.LastIndex(controllerImage, ":")
	testkube.Helm(p.T, "install", testkube.Release, testkube.Chart, "--kubeconfig="+kubeconfigPath, "--namespace="+p.Name,
		"--set=image.repository="+controllerImage[:tag], "--set=image.tag="+controllerImage[tag+1:],
		"--set=protectDeployments=true", "--set=eppConfigMaps={router-epp}", "--set=prometheusURL=http://prometheus.monitoring.svc:9090")
}

func (p *pool) waitForDeployment(name string) {
	p.T.Helper()
	testkube.WaitFor(p.T, 2*time.Minute, func() error {
		deployment := testkube.Get(p.Namespace, name, &appsv1.Deployment{})
		if deployment.Status.AvailableReplicas == *deployment.Spec.Replicas {
			return nil
		}
		return fmt.Errorf("deployment %s: %d of %d pods available", name, deployment.Status.AvailableReplicas, *deployment.Spec.Replicas)
	})
}

func (p *pool) pods(labels client.MatchingLabels) []corev1.Pod {
	p.T.Helper()
	var pods corev1.PodList
	if err := kube.List(p.T.Context(), &pods, client.InNamespace(p.Name), labels); err != nil {
		p.T.Fatal(err)
	}
	return pods.Items
}

func (p *pool) anyPod(labels client.MatchingLabels) corev1.Pod {
	p.T.Helper()
	pods := p.pods(labels)
	if len(pods) == 0 {
		p.T.Fatalf("no pod has the labels %v", labels)
	}
	return pods[0]
}

func (p *pool) killController() {
	p.T.Helper()
	for _, pod := range p.pods(client.MatchingLabels{"app.kubernetes.io/instance": testkube.Release}) {
		p.deletePod(pod, client.GracePeriodSeconds(0))
	}
}

func (p *pool) deletePod(pod corev1.Pod, options ...client.DeleteOption) {
	p.T.Helper()
	if err := kube.Delete(p.T.Context(), &pod, options...); err != nil {
		p.T.Fatal(err)
	}
}

// crashContainer keeps the pod, unlike deletePod.
func (p *pool) crashContainer(pod corev1.Pod, name string) {
	p.T.Helper()
	index := slices.IndexFunc(pod.Status.ContainerStatuses, func(s corev1.ContainerStatus) bool { return s.Name == name })
	if index < 0 {
		p.T.Fatalf("pod %s has no container %s", pod.Name, name)
	}
	id := strings.TrimPrefix(pod.Status.ContainerStatuses[index].ContainerID, "containerd://")
	code, output, err := cluster.Exec(p.T.Context(), []string{"crictl", "stop", "--timeout=0", id})
	if err != nil {
		p.T.Fatal(err)
	}
	if code != 0 {
		message, _ := io.ReadAll(output)
		p.T.Fatalf("stop container %s of %s: %s", name, pod.Name, message)
	}
}

func (p *pool) affinityHeader() string {
	p.T.Helper()
	var config struct {
		Plugins []struct {
			Parameters struct {
				RevisionGating struct {
					Affinity struct {
						Sources []struct{ Header string }
					}
				} `yaml:"revisionGating"`
			}
		}
	}
	configMap := testkube.Get(p.Namespace, "router-epp", &corev1.ConfigMap{})
	if err := yaml.Unmarshal([]byte(configMap.Data[routerConfigKey]), &config); err != nil {
		p.T.Fatal(err)
	}
	for _, plugin := range config.Plugins {
		for _, source := range plugin.Parameters.RevisionGating.Affinity.Sources {
			if source.Header != "" {
				return source.Header
			}
		}
	}
	p.T.Fatal("the router config has no affinity header")
	return ""
}

// blockRouterReloads changes a setting the screener reads only at startup, so it
// refuses this config and every later one.
func (p *pool) blockRouterReloads() {
	p.T.Helper()
	configMap := testkube.Get(p.Namespace, "router-epp", &corev1.ConfigMap{})
	header := p.affinityHeader()
	configMap.Data[routerConfigKey] = strings.Replace(configMap.Data[routerConfigKey], header, header+"-changed", 1)
	if err := kube.Update(p.T.Context(), configMap); err != nil {
		p.T.Fatal(err)
	}
}

func (p *pool) reconfigureSimulators(version, config string) {
	p.T.Helper()
	for _, pod := range p.pods(client.MatchingLabels{"revision": version}) {
		url := p.proxyURL("pods", pod.Name+":8000", "/admin/config")
		response, err := apiServer.Post(url, "application/json", strings.NewReader(config))
		if err != nil {
			p.T.Fatal(err)
		}
		response.Body.Close()
		if response.StatusCode != http.StatusOK {
			p.T.Fatalf("reconfigure %s: %s", pod.Name, response.Status)
		}
	}
}

func (p *pool) proxyURL(resource, name, path string) string {
	return fmt.Sprintf("%s/api/v1/namespaces/%s/%s/%s/proxy%s", apiURL, p.Name, resource, name, path)
}

// assertStrayUnused also checks that the counter works, because a pod that
// never served a request does not export it.
func (p *pool) assertStrayUnused(servingVersion string) {
	p.T.Helper()
	if p.servedBy(servingVersion) == 0 {
		p.T.Errorf("pods of version %s served no requests", servingVersion)
	}
	if served := p.servedBy("stray"); served != 0 {
		p.T.Errorf("the pod outside the rollout served %v requests", served)
	}
}

func (p *pool) servedBy(version string) float64 {
	p.T.Helper()
	pods := p.pods(client.MatchingLabels{"revision": version})
	if len(pods) == 0 {
		p.T.Fatalf("version %s has no pods", version)
	}
	var served float64
	for _, pod := range pods {
		served += p.requestsServed(pod.Name)
	}
	return served
}

func (p *pool) requestsServed(pod string) float64 {
	p.T.Helper()
	metrics, err := p.scrape(pod+":8000", "vllm:request_success_total")
	if err != nil {
		p.T.Fatal(err)
	}
	var served float64
	for _, metric := range metrics {
		served += metric.GetCounter().GetValue()
	}
	return served
}

func (p *pool) scrape(podPort, family string) ([]*dto.Metric, error) {
	content, err := get(p.proxyURL("pods", podPort, "/metrics"))
	if err != nil {
		return nil, err
	}
	parser := expfmt.NewTextParser(model.UTF8Validation)
	families, err := parser.TextToMetricFamilies(strings.NewReader(content))
	if err != nil {
		return nil, err
	}
	return families[family].GetMetric(), nil
}

func (p *pool) dumpOnFailure() {
	if !p.T.Failed() {
		return
	}
	ctx := context.Background()
	var events eventsv1.EventList
	if err := kube.List(ctx, &events, client.InNamespace(p.Name)); err != nil {
		p.T.Log(err)
	}
	for _, event := range events.Items {
		p.T.Logf("%s %s/%s %s: %s", event.EventTime.Format(time.TimeOnly), event.Regarding.Kind, event.Regarding.Name, event.Reason, event.Note)
	}
	var pods corev1.PodList
	if err := kube.List(ctx, &pods, client.InNamespace(p.Name)); err != nil {
		p.T.Log(err)
	}
	for _, pod := range pods.Items {
		for _, container := range pod.Spec.Containers {
			logs, err := get(fmt.Sprintf("%s/api/v1/namespaces/%s/pods/%s/log?container=%s&tailLines=20", apiURL, p.Name, pod.Name, container.Name))
			p.T.Logf("--- %s/%s (%s) %v\n%s", pod.Name, container.Name, pod.Status.Phase, err, logs)
		}
	}
}

func get(url string) (string, error) {
	response, err := apiServer.Get(url)
	if err != nil {
		return "", err
	}
	defer response.Body.Close()
	content, err := io.ReadAll(response.Body)
	if err != nil {
		return "", err
	}
	if response.StatusCode != http.StatusOK {
		return "", fmt.Errorf("get %s: %s", url, response.Status)
	}
	return string(content), nil
}
