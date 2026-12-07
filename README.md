# inference-gateway

A load-balanced inference service written in Go. A gateway routes requests across a pool of model workers.

**Status:** work in progress.

## Running

Requires Go 1.22 or newer.

```
go run . -addr :8080
curl localhost:8080/healthz
```

## License

MIT
