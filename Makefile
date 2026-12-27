MODULES := gen pkg services/api-gateway services/clip-service services/upload-service services/transcode-worker services/feed-service
PKGS    := $(addsuffix /...,$(addprefix ./,$(MODULES)))

.PHONY: tools gen lint test test-integration test-web check-config e2e up down smoke chaos bench kind-up kind-down

tools: ## Install the protobuf generators into ./bin
	GOBIN=$(CURDIR)/bin go install google.golang.org/protobuf/cmd/protoc-gen-go@v1.36.12
	GOBIN=$(CURDIR)/bin go install google.golang.org/grpc/cmd/protoc-gen-go-grpc@v1.6.2

gen: ## Regenerate gRPC and SQL code
	buf lint && buf generate
	cd services/api-gateway && sqlc generate
	cd services/clip-service && sqlc generate
	cd services/upload-service && sqlc generate

lint:
	golangci-lint run --build-tags integration $(PKGS)

test: ## Unit tests; no Docker needed
	go test -race $(PKGS)

test-integration: ## Unit and integration tests; needs Docker
	go test -race -tags integration $(PKGS)

test-web: ## Lint, type-check, test and build the frontend
	cd web && pnpm install --frozen-lockfile && pnpm lint && pnpm test && pnpm build

check-config: ## Check the alerts, Kubernetes manifests and CI workflow; needs Docker
	docker run --rm -v $(CURDIR)/deploy/observability:/c -w /c --entrypoint promtool prom/prometheus:v3.17.0 test rules rules_test.yml
	docker run --rm -v $(CURDIR)/deploy/observability:/etc/prometheus --entrypoint promtool prom/prometheus:v3.17.0 check config /etc/prometheus/prometheus.yml
	kubectl kustomize deploy/k8s/kind >/dev/null
	kubectl kustomize deploy/k8s/kind/infra >/dev/null
	docker run --rm -v $(CURDIR):/repo -w /repo rhysd/actionlint:1.7.12

e2e: ## The whole journey in a real browser; needs `make up`, Chrome and ffmpeg
	cd web && pnpm e2e

# Two steps on purpose: with Compose 2.38.1, "up --build" rebuilt images but
# left the old containers running.
up:
	docker compose build
	docker compose up -d

down: ## Stop the stack, keeping its data
	docker compose down

smoke: ## End-to-end check against the running stack
	./scripts/smoke.sh

ROUNDS ?= 5
chaos: ## Kill workers, Kafka and Postgres in the running stack, and check every clip
	./test/chaos.py --rounds $(ROUNDS)

bench: ## Load and chaos tests on a stack of their own; needs k6 and a quiet machine
	./test/bench.sh

kind-up: ## Run on a local Kubernetes cluster instead; needs kind and kubectl
	./scripts/kind-up.sh

kind-down: ## Delete the cluster and its data
	kind delete cluster --name clipforge
