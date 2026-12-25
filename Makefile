CONTROLLER_GEN := go run sigs.k8s.io/controller-tools/cmd/controller-gen@v0.21.0
IMAGE ?= inference-canary:dev

ROUTER_CHART ?= ../llm-d-router/config/charts/llm-d-router-standalone

.PHONY: generate build test image e2e e2e-router

generate:
	$(CONTROLLER_GEN) object paths=./api/... crd paths=./api/... output:crd:dir=config/crd

build: generate
	CGO_ENABLED=0 go build -trimpath -ldflags=-s -o bin/manager ./cmd/manager

test: generate
	go vet -tags e2e ./...
	@# The test cache misses controller changes: test/integration builds it itself.
	go test -race -count=1 ./...

image:
	docker build -t $(IMAGE) .

e2e: generate image
	IMAGE=$(IMAGE) go test -tags e2e -count=1 -v -timeout 25m ./test/e2e

e2e-router:
	helm template router $(ROUTER_CHART) -n e2e-namespace -f test/e2e/testdata/router-values.yaml > test/e2e/testdata/router.yaml
