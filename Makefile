IMAGE ?= ghcr.io/scclabs/arcio:dev
TARGET ?= x86_64-unknown-linux-musl
DOCKER_PLATFORM ?= $(if $(findstring aarch64,$(TARGET)),linux/arm64,linux/amd64)
VERSION ?= 0.1.0
REVISION ?= $(shell git rev-parse --short=12 HEAD 2>/dev/null || echo unknown)
CHART_VERSION ?= $(VERSION)

.PHONY: test lint helm-lint helm-template helm-package build-linux image-push

test:
	cargo test --workspace

lint:
	cargo clippy --workspace --all-targets -- -D warnings

helm-lint:
	helm lint ./charts/arcio

helm-template:
	helm template arcio ./charts/arcio --namespace arcio-system >/dev/null
	helm template arcio ./charts/arcio --namespace arcio-system \
		--set controller.replicas=2 \
		--set node.writeBufEnabled=false \
		--set node.nvmeL2CacheDir=/var/lib/arcio/nvme-cache >/dev/null

helm-package:
	mkdir -p dist
	helm package ./charts/arcio --version $(CHART_VERSION) --app-version $(CHART_VERSION) --destination dist

build-linux:
	cargo build --release --target $(TARGET) --bin arcd --bin arcctl
	mkdir -p dist
	cp target/$(TARGET)/release/arcd dist/arcd
	cp target/$(TARGET)/release/arcctl dist/arcctl

image-push: build-linux
	docker buildx build --platform $(DOCKER_PLATFORM) \
		--build-arg VERSION=$(VERSION) \
		--build-arg REVISION=$(REVISION) \
		-t $(IMAGE) --push .
