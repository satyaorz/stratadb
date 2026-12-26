.PHONY: check test fmt verify-traces verify-matrix

fmt:
	gofmt -w $$(find . -name '*.go')

test:
	go test -race ./...

verify-traces:
	python3 scripts/verify.py docs/results/failover-*.jsonl

verify-matrix:
	python3 scripts/report.py docs/results/full.jsonl --check docs/results/full.md

check: verify-traces verify-matrix
	python3 -m unittest discover -s scripts -p 'test_*.py'
	@files="$$(gofmt -l .)"; if [ -n "$$files" ]; then echo "Run make fmt for $$files"; exit 1; fi
	go mod verify
	go vet ./...
	$(MAKE) test

.PHONY: generate build demo-single demo-lsm

generate:
	GOBIN=$(CURDIR)/bin go install google.golang.org/protobuf/cmd/protoc-gen-go@v1.36.11
	GOBIN=$(CURDIR)/bin go install google.golang.org/grpc/cmd/protoc-gen-go-grpc@v1.6.1
	PATH="$(CURDIR)/bin:$$PATH" protoc --go_out=paths=source_relative:. --go-grpc_out=paths=source_relative:. api/strata/v1/strata.proto

build:
	go build -o bin/ ./cmd/...

demo-single: build
	python3 scripts/single.py

demo-lsm: build
	python3 scripts/single.py --lsm

.PHONY: smoke-cluster compose
smoke-cluster: build
	python3 scripts/nodes.py

compose:
	CGO_ENABLED=0 go build -o bin/ ./cmd/...
	docker compose build a
	docker compose up -d --no-build

.PHONY: demo demo-raft-lsm test-faults lab
lab: build
	go build -tags lab -o bin/stratad-lab ./cmd/stratad

demo: lab
	python3 scripts/demo.py

demo-raft-lsm: lab
	python3 scripts/demo.py --engine lsm

test-faults: lab
	go test -race -count=2 ./test/cluster
	python3 scripts/nodes.py
	SEED=17 python3 scripts/demo.py
	SEED=92 python3 scripts/demo.py
	python3 scripts/nodes.py --engine lsm
	SEED=17 python3 scripts/demo.py --engine lsm
	SEED=92 python3 scripts/demo.py --engine lsm

.PHONY: bench bench-full bench-preview bench-engines
bench: build
	python3 scripts/bench.py

bench-full: build
	python3 scripts/bench.py --full

bench-preview: build
	python3 scripts/bench.py --preview --engine both

bench-engines: build
	python3 scripts/bench.py --full --engine both

.PHONY: bench-disk
bench-disk: build
	python3 scripts/bench.py --disk-probe
