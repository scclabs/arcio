IMAGE ?= ghcr.io/scclabs/arcio:dev
TARGET ?= x86_64-unknown-linux-musl
DOCKER_PLATFORM ?= $(if $(findstring aarch64,$(TARGET)),linux/arm64,linux/amd64)

.PHONY: test build-linux image-push

test:
	cargo test --workspace

build-linux:
	cargo build --release --target $(TARGET) --bin arcd --bin arcctl
	mkdir -p dist
	cp target/$(TARGET)/release/arcd dist/arcd
	cp target/$(TARGET)/release/arcctl dist/arcctl

image-push: build-linux
	docker buildx build --platform $(DOCKER_PLATFORM) -t $(IMAGE) --push .
