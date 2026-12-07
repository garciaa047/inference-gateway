# inference-gateway

A load-balanced inference service written in Go. A gateway routes requests across a pool of model workers.

**Status:** work in progress.

## Running

Requires Go 1.22 or newer.

Start a fake worker, which answers `POST /embed` with dummy vectors:

```
go run ./cmd/fakeworker -addr :9000
```

Start the gateway in front of it. Every request except `/healthz` is forwarded to the
URL given by `-backend`:

```
go run ./cmd/gateway -addr :8080 -backend http://localhost:9000
curl localhost:8080/healthz
curl -X POST localhost:8080/embed -d '{"inputs": ["hello world"]}'
```

Run the tests with `go test ./...`.

## License

MIT
