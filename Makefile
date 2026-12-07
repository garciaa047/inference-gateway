.PHONY: build test vet fmt run-worker run-gateway clean

build:
	go build -o bin/ ./cmd/...

test:
	go test ./...

vet:
	go vet ./...

fmt:
	gofmt -l -w .

run-worker:
	go run ./cmd/fakeworker -addr :9000

run-gateway:
	go run ./cmd/gateway -addr :8080 -backend http://localhost:9000

clean:
	rm -rf bin/
