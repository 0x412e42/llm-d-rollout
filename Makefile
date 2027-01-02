CONTROLLER_GEN := go run sigs.k8s.io/controller-tools/cmd/controller-gen@v0.21.0
HELM := go run helm.sh/helm/v4/cmd/helm@v4.3.0
KUBECTL_VALIDATE := go run sigs.k8s.io/kubectl-validate@v0.0.4
CHART := config/charts/llm-d-rollout
SAMPLE_MODEL := config/charts/sample-model
IMAGE ?= inference-canary:dev
ROUTER_CHART ?= ../llm-d-router/config/charts/llm-d-router-standalone

.PHONY: generate build test verify-chart image e2e e2e-router

generate:
	$(CONTROLLER_GEN) object paths=./api/... crd:allowDangerousTypes=true paths=./api/... output:crd:dir=$(CHART)/crds

build: generate
	CGO_ENABLED=0 go build -trimpath -ldflags=-s -o bin/manager ./cmd/manager

test: generate
	go vet -tags e2e ./...
	@# The test cache misses controller changes: test/integration builds it itself.
	go test -race -count=1 ./...

verify-chart: generate
	$(HELM) lint --strict $(CHART) -f $(CHART)/ci/values.yaml
	$(HELM) lint --strict $(SAMPLE_MODEL) -f $(SAMPLE_MODEL)/ci/values.yaml
	mkdir -p bin
	$(HELM) template inference-canary $(CHART) -f $(CHART)/ci/values.yaml > bin/chart.yaml
	$(HELM) template sample-model $(SAMPLE_MODEL) -f $(SAMPLE_MODEL)/ci/values.yaml > bin/sample-model.yaml
	@# Schemas of the current cluster would replace the local CRD.
	KUBECONFIG=/dev/null $(KUBECTL_VALIDATE) bin/chart.yaml bin/sample-model.yaml config/samples --local-crds $(CHART)/crds

image:
	docker build -t $(IMAGE) .

e2e: generate image
	IMAGE=$(IMAGE) go test -tags e2e -count=1 -v -timeout 25m ./test/e2e

e2e-router:
	$(HELM) template router $(ROUTER_CHART) -n e2e-namespace -f test/e2e/testdata/router-values.yaml > test/e2e/testdata/router.yaml
