CONTROLLER_GEN := go run sigs.k8s.io/controller-tools/cmd/controller-gen@v0.21.0
IMAGE ?= inference-canary:dev

.PHONY: generate build test image e2e

generate:
	$(CONTROLLER_GEN) object paths=./api/... crd paths=./api/... output:crd:dir=config/crd

build: generate
	CGO_ENABLED=0 go build -trimpath -ldflags=-s -o bin/manager ./cmd/manager

test: generate
	go vet ./...
	go test -race ./...

image:
	docker build -t $(IMAGE) .

e2e: generate
	./test/e2e/run.sh
