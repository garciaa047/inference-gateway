.PHONY: build test vet fmt proto run-worker run-gateway clean

build:
	go build -o bin/ ./cmd/...

test:
	go test ./...

vet:
	go vet ./...

fmt:
	gofmt -l -w .

# Rebuild the Go code after changing worker.proto.
proto:
	go run github.com/bufbuild/buf/cmd/buf@v1.76.0 generate internal/workerpb --template internal/workerpb/buf.gen.yaml

run-worker:
	go run ./cmd/fakeworker -addr :9000

run-gateway:
	go run ./cmd/gateway -addr :8080 -backend http://localhost:9000

clean:
	rm -rf bin/
