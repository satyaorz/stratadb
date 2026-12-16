.PHONY: check test fmt

fmt:
	gofmt -w $$(find . -name '*.go')

test:
	go test -race ./...

check:
	@files="$$(gofmt -l .)"; if [ -n "$$files" ]; then echo "Run make fmt for $$files"; exit 1; fi
	go mod verify
	go vet ./...
	$(MAKE) test
