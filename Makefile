.PHONY: build build-all test test-cometbft-patch lint fmt proto init up up-full down down-clean status logs logs-abci integration byzantine determinism determinism-mixed v119-chaos v119-state-sync v119-multiprocess-app benchmark benchmark-k6 sdk-test native-shell-quality acceptance-guard clean help

BINARY=bin/amid
COMPOSE_FILE=deploy/docker-compose.yml
COMPOSE_MON_FILE=deploy/docker-compose.monitoring.yml
VERSION ?= $(shell git describe --tags --always --dirty 2>/dev/null || echo dev)
COMMIT  ?= $(shell git rev-parse --short HEAD 2>/dev/null || echo none)
DATE    ?= $(shell date -u +%Y-%m-%dT%H:%M:%SZ)
LDFLAGS  = -s -w -X main.version=$(VERSION) -X main.commit=$(COMMIT) -X main.date=$(DATE)

# Local builds target THIS machine, not whatever architecture the `go` toolchain
# happens to be. An Intel toolchain on Apple silicon defaults GOARCH to amd64, so
# a plain `go build` silently emits binaries that die with "bad CPU type in
# executable" on the machine that produced them. Override BUILD_GOOS/BUILD_GOARCH
# (or set them in the environment) for a deliberate cross build.
HOST_OS      := $(shell uname -s | tr '[:upper:]' '[:lower:]')
HOST_MACHINE := $(shell uname -m)
BUILD_GOOS   ?= $(HOST_OS)
BUILD_GOARCH ?= $(if $(filter arm64 aarch64,$(HOST_MACHINE)),arm64,$(if $(filter x86_64 amd64,$(HOST_MACHINE)),amd64,$(HOST_MACHINE)))
GOBUILD       = GOOS=$(BUILD_GOOS) GOARCH=$(BUILD_GOARCH) go build

help: ## Show this help
	@grep -E '^[a-zA-Z_-]+:.*?## .*$$' $(MAKEFILE_LIST) | sort | awk 'BEGIN {FS = ":.*?## "}; {printf "\033[36m%-20s\033[0m %s\n", $$1, $$2}'

build: ## Build the ABCI application binary
	$(GOBUILD) -ldflags "$(LDFLAGS)" -o $(BINARY) ./cmd/amid

build-all: ## Build all binaries (amid, sage-gui, sage-cli)
	$(GOBUILD) -ldflags "$(LDFLAGS)" -o bin/amid ./cmd/amid
	$(GOBUILD) -ldflags "$(LDFLAGS)" -o bin/sage-gui ./cmd/sage-gui
	$(GOBUILD) -ldflags "$(LDFLAGS)" -o bin/sage-cli ./cmd/sage-cli

test: ## Run unit tests
	go test ./... -v -count=1 -race -timeout 30m

test-cometbft-patch: ## Run local CometBFT state-sync and rolling restart regressions
	go test -race ./cmd/sage-gui -run '^TestDashboardBlocksQuorumRestart$$' -count=1
	cd third_party/cometbft && go test ./statesync ./blocksync ./node ./state ./store -run '^(TestReceiveOversizedSnapshotWithoutActiveSyncDoesNotPanic|TestStateSyncSealAbort.*|TestStateSyncBootstrapRestart.*|TestBlockSyncQuorumBlockingPowerRoundsUp|TestOfflineStateSyncHeight.*|TestLoadStateFromDBOrGenesisDocProviderCachesOnlyGenesisBeforeStateSync|TestRecoverStateSyncGenesisDocDBResidue.*|TestStateSyncGenesisDocDBResidue.*|TestPersistStateSyncBootstrap.*|TestCompleteStateSyncBootstrap.*|TestBootstrapAtomicallyPersistsEffectiveStateSyncHeight|TestStateSyncBootstrapComplete.*|TestRecoverIncompleteStateSyncBootstrap.*)$$' -count=1 -race

lint: ## Run linter
	golangci-lint run ./...

fmt: ## Format Go code
	gofmt -w .

vet: ## Run go vet
	go vet ./...

proto: ## Generate protobuf code
	buf generate api/proto

init: ## Initialize 4-node testnet configuration
	bash deploy/init-testnet.sh

up: ## Start 4-validator network
	docker compose -f $(COMPOSE_FILE) up -d --build

up-full: ## Start network with monitoring (Prometheus + Grafana)
	docker compose -f $(COMPOSE_FILE) -f $(COMPOSE_MON_FILE) up -d --build

down: ## Stop network
	docker compose -f $(COMPOSE_FILE) down

down-clean: ## Stop network and wipe all data
	docker compose -f $(COMPOSE_FILE) down -v --remove-orphans

status: ## Check network status
	@echo "==> Node 0 (localhost:26657):" && curl -s http://localhost:26657/status | python3 -m json.tool 2>/dev/null | grep -E 'latest_block_height|catching_up' || echo "  Not running"
	@echo "==> Node 1 (localhost:26757):" && curl -s http://localhost:26757/status | python3 -m json.tool 2>/dev/null | grep -E 'latest_block_height|catching_up' || echo "  Not running"
	@echo "==> Node 2 (localhost:26857):" && curl -s http://localhost:26857/status | python3 -m json.tool 2>/dev/null | grep -E 'latest_block_height|catching_up' || echo "  Not running"
	@echo "==> Node 3 (localhost:26957):" && curl -s http://localhost:26957/status | python3 -m json.tool 2>/dev/null | grep -E 'latest_block_height|catching_up' || echo "  Not running"

logs: ## View all container logs
	docker compose -f $(COMPOSE_FILE) logs -f

logs-abci: ## View ABCI application logs
	docker compose -f $(COMPOSE_FILE) logs -f abci0 abci1 abci2 abci3

integration: ## Run integration tests (requires running network)
	go test ./test/integration/... -v -count=1 -timeout 300s -tags=integration

byzantine: ## Run Byzantine fault tolerance tests (requires running network)
	go test ./test/byzantine/... -v -count=1 -timeout 120s -tags=byzantine

determinism: ## Stand up an isolated 4-node devnet and assert byte-identical AppHash across nodes (audit residual #6; ~15-20 min, cold build)
	bash deploy/scripts/run-determinism.sh

determinism-mixed: ## Rehearse app-v30 across two arm64 and two amd64 validators (~25-45 min)
	DET_MIXED_ARCH=1 DET_REBUILD=1 DET_BLOCK_TIME=300ms DET_TIMEOUT=7200s \
		DET_TEST=TestAppHashDeterminism_AppV30Activation \
		bash deploy/scripts/run-determinism.sh

v119-chaos: ## Run isolated real Comet/ABCI SIGKILL and P2P-firewall fault gates
	bash deploy/scripts/run-v11.9-chaos.sh

v119-state-sync: ## Run integrated authorized sage-gui/Comet state-sync wire gate
	bash deploy/scripts/run-v11.9-state-sync.sh

v119-multiprocess-app: ## Run the bounded app-v20 subprocess replay/reconfiguration oracle
	bash deploy/scripts/run-v11.9-multiprocess.sh

benchmark: ## Run authenticated load test (Python, Ed25519 signed)
	cd test/benchmark && pip install -q httpx pynacl && python load_test.py

benchmark-k6: ## Run k6 load test (requires pre-configured auth bypass or k6 Ed25519 extension)
	k6 run test/benchmark/load.js

bench-longmemeval-smoke: ## Smoke-test the LongMemEval-S harness against a running SAGE node (5 questions)
	pip install -q -r bench/longmemeval/requirements.txt && PYTHONUNBUFFERED=1 python3 bench/longmemeval/run.py --limit 5 $(BENCH_ARGS)

bench-longmemeval: ## Run full LongMemEval-S benchmark - slow (hours); writes bench/results/longmemeval-<sha>-<run>.json
	pip install -q -r bench/longmemeval/requirements.txt && PYTHONUNBUFFERED=1 python3 bench/longmemeval/run.py $(BENCH_ARGS)

bench-locomo-fetch: ## Fetch LoCoMo at explicit LOCOMO_DATA_REVISION; validate cached source/hash receipt
	python3 bench/fetch_locomo.py

bench-locomo-smoke: bench-locomo-fetch ## Smoke-test the LoCoMo harness against a running SAGE node (5 questions)
	pip install -q -r bench/locomo/requirements.txt && \
		LOCOMO_DATA_PATH=bench/locomo/data/locomo10.json PYTHONUNBUFFERED=1 python3 bench/locomo/run.py --limit 5 $(BENCH_ARGS)

bench-locomo: bench-locomo-fetch ## Run full LoCoMo benchmark; writes bench/results/locomo-<sha>-<run>.json
	pip install -q -r bench/locomo/requirements.txt && \
		LOCOMO_DATA_PATH=bench/locomo/data/locomo10.json PYTHONUNBUFFERED=1 python3 bench/locomo/run.py $(BENCH_ARGS)

bench-taint: ## Measure governance taint constants (stand-in over Badger); writes bench/results/taint-<sha>-<goarch>.json
	go run ./cmd/sage-taint-bench -out bench/results/taint-$$(git rev-parse --short HEAD)-$$(go env GOARCH).json $(BENCH_ARGS)

bench-taint-real: ## Exercise real app-v30 taint code; writes bench/results/taint-real-<sha>-<goarch>.json
	go run ./cmd/sage-taint-realbench -out bench/results/taint-real-$$(git rev-parse --short HEAD)-$$(go env GOARCH).json $(BENCH_ARGS)

sdk-test: ## Run Python SDK tests
	cd sdk/python && pip install -e ".[dev]" && pytest -v

native-shell-quality: ## Run Go/Rust native-shell contract, lint, test, and release-build gates
	bash scripts/native-shell-quality.sh

acceptance-guard: ## Run ACCEPTANCE_COMMAND with isolated HOME/SAGE_HOME and verify global endpoint cleanup
	@test -n "$(ACCEPTANCE_COMMAND)" || (echo "usage: make acceptance-guard ACCEPTANCE_COMMAND='<command>'" >&2; exit 64)
	bash scripts/acceptance-endpoint-guard.sh bash -lc "$(ACCEPTANCE_COMMAND)"

clean: ## Remove build artifacts
	rm -rf bin/ deploy/genesis/

tidy: ## Run go mod tidy
	go mod tidy
