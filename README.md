# inference-gateway

A load-balanced inference service written in Go. A gateway routes requests across a pool of model workers.

**Status:** work in progress.

## Running

Requires Go 1.22 or newer.

The gateway forwards every request except `/healthz` to the URL given by `-backend`.

```
go run ./cmd/gateway -addr :8080 -backend http://localhost:9000
curl localhost:8080/healthz
```

## License

MIT
