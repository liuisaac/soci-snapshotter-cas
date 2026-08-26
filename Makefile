GO ?= go
BIN := bin
CMDS := scas-index scas-inspect scas-eval scas-read scas-fixture

.PHONY: all build test vet race bench perf reproduce clean
all: test build

build:
	@mkdir -p $(BIN)
	@for cmd in $(CMDS); do $(GO) build -trimpath -o $(BIN)/$$cmd ./cmd/$$cmd; done

test:
	$(GO) test ./...

vet:
	$(GO) vet ./...

race:
	$(GO) test -race ./pkg/store ./pkg/runtime ./pkg/index ./pkg/chunker

bench:
	$(GO) test ./pkg/chunker -run '^$$' -bench 'BenchmarkFastCDC|BenchmarkProductionProfiles' -benchtime=3x -benchmem
	$(GO) test ./benchmarks -run '^$$' -bench . -benchtime=3x -benchmem

perf: build
	./scripts/run-performance-suite.sh

reproduce: perf

clean:
	rm -rf $(BIN) .validation .performance
