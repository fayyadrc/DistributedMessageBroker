STATICCHECK ?= $(shell go env GOPATH)/bin/staticcheck

.PHONY: run build test bench check

run:
	go run ./relay/cmd/relay-broker

build:
	go build ./...

test:
	go test -race -cover ./...

bench:
	go test -run '^$$' -bench . -benchmem ./...

check:
	go vet ./...
	$(STATICCHECK) ./...
	$(MAKE) test
