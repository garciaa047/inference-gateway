# inference-gateway

A load-balanced inference service written in Go. A gateway routes requests across a pool of model workers.

**Status:** work in progress.

## Running

Requires Go 1.22 or newer. Run the tests with `go test ./...`.

### Workers

Start one or more fake workers, which answer `POST /embed` with dummy vectors:

```
go run ./cmd/fakeworker -addr :9000
go run ./cmd/fakeworker -addr :9001
```

Workers answer after 20ms by default. `-delay` changes that, `-delay-dist lognormal`
makes it vary, and `-slow-rate` and `-slow-factor` make some or all requests slower.
To test failover, `-error-rate` answers that fraction of requests with 500, `-hang-rate`
never answers that fraction, and `-crash-after` exits the worker after the given time.

To serve real embeddings from all-MiniLM-L6-v2 instead, download the model and the ONNX
Runtime library into `models/` once, then start the worker in its place. It needs cgo
(a C compiler on the PATH):

```
go run ./cmd/fetchmodel
go run ./cmd/worker -addr :9000
```

The worker runs requests that queue up while the model is busy as one batch of up to
`-max-batch` inputs (default 32; 1 turns batching off). `-max-wait` (default 0) lets a
batch that is not full wait that long for more requests. `-threads` sets the ONNX Runtime
threads per run. At most `-max-queue` requests (default 256) wait for the model; more
get 503 with `Retry-After` at once, and so do requests that the queue would hold past
their deadline. Batch size, model time, queue wait and turned-away
requests are on the worker's `/metrics`.

Both workers also serve the same API over gRPC on a second port when given `-grpc-addr`.
The service is defined in `internal/workerpb/worker.proto`; run `make proto` after
changing it.

### Gateway

Start the gateway in front of the workers. `-backend` takes a comma-separated list of URLs.
Every request except `/healthz` is forwarded to one of them:

```
go run ./cmd/gateway -addr :8080 -backend http://localhost:9000,http://localhost:9001
curl localhost:8080/healthz
curl -X POST localhost:8080/embed -d '{"inputs": ["hello world"]}'
```

A `grpc://` URL makes the gateway call that worker over gRPC instead. Clients still send
JSON over HTTP, and only `POST /embed` works on such a backend:

```
go run ./cmd/fakeworker -addr :9000 -grpc-addr :9100
go run ./cmd/gateway -addr :8080 -backend grpc://localhost:9100
```

Gateway flags:

- `-policy` picks the balancing policy: `round-robin` (default), `least-conn`, `p2c`
  (draws two backends at random and takes the one with fewer requests in flight) or
  `prefix-hash`.
- `prefix-hash` sends completion requests whose `prompt` or `messages` start with the same
  `-prefix-bytes` (default 256) to the same backend, so it can reuse its prompt cache. A
  backend with more than `-load-factor` times the average requests in flight (default
  `1.25`, 0 means no limit) passes new ones on to the next backend. Requests without a
  prompt are balanced like `p2c`.
- `-timeout` sets the upstream timeout per request (default `10s`). A backend that times
  out gets a 504, one that can't be reached a 502. The time left is sent to the backend
  in an `X-Timeout-Ms` header, and the worker drops a request whose time ran out while it
  was queued. A client can send the same header to ask for a shorter timeout.
- `-health-interval` (default `2s`, 0 turns it off) and `-health-timeout` (default `1s`):
  the gateway probes each backend's `/healthz` (the standard gRPC health service on
  `grpc://` backends) and skips backends that fail; with none left it answers 503.
- `-eject-after` (default 5, 0 turns it off): after that many 5xx responses in a row a
  backend gets no requests for `-eject-time` (default `5s`). Each time it is ejected
  again before a successful request, the time doubles, up to `-eject-max-time` (default
  `1m`). A 503 with `Retry-After` means the backend is busy, so it does not count. At most
  `-eject-max-fraction` of the backends (default `0.5`) are ejected at once, so a lone
  backend never is.
- `-retries` (default 1): a request that gets a 502 or 503 is sent again to another
  backend. Retries are limited to `-retry-budget` of the requests (default `0.2`, 0
  means no limit), plus a reserve of 10. Request bodies over 1 MiB get a 413.
- `-hedge-after` (off by default): a request whose backend has not answered by then is
  also sent to a second backend; the first good answer is used and the other request is
  cancelled. Hedges are limited to `-hedge-budget` of the requests (default `0.1`, 0
  means no limit), plus a reserve of 10.

Prometheus metrics are served on `/metrics`. Retries and hedges show up there as
`gateway_retries_total` and `gateway_hedges_total`.

### Backend pools

To serve several models, give each its own workers with `-pools` and a JSON file. Requests
to a pool's path go to that pool only; everything else goes to the `-backend` workers:

```json
[
  {
    "name": "llm",
    "path": "/v1/",
    "backends": ["http://localhost:8001", "http://localhost:8002"],
    "policy": "prefix-hash",
    "prefix_bytes": 512,
    "load_factor": 1.5,
    "timeout": "60s",
    "health_path": "/health",
    "max_in_flight": 256
  }
]
```

```
go run ./cmd/gateway -backend http://localhost:9000 -pools pools.json
```

A path ending in `/` covers everything below it. `policy`, `prefix_bytes`, `load_factor`
and `timeout` default to the flags, `health_path` to `/healthz`. Over `max_in_flight`
(default no limit) requests get 503 with `Retry-After`, counted in
`gateway_pool_rejected_total`. Streamed responses are passed on as they arrive. Hedging
applies only to the `-backend` workers.

### Rate limiting

To limit how fast each client can send, point the gateway at Redis and set a limit:

```
go run ./cmd/gateway -backend http://localhost:9000 -redis-addr localhost:6379 -rate-limit 100
```

Each client may send `-rate-limit` requests per `-rate-window` (default `1s`); more get
429 with `Retry-After`. Clients are told apart by their `X-Api-Key` header, or by address
when they send none. Several gateways sharing one Redis share the limits. If Redis does
not answer within 50ms the request goes through unchecked.

### Worker registration

Workers can also join the gateway on their own. Give the gateway an admin port, which is
kept apart from the public one, and point each worker at it with `-register`:

```
go run ./cmd/gateway -addr :8080 -admin-addr :8090
go run ./cmd/fakeworker -addr :9000 -register http://localhost:8090
```

A worker sends a heartbeat every `-heartbeat` (default `2s`); the gateway drops a
registered worker it has not heard from for `-heartbeat-ttl` (default `6s`). Workers
announce `http://localhost:<port>` unless `-advertise` gives another URL, such as their
`grpc://` one. Backends from `-backend` never expire, and both can be used together.

A worker that is stopped with Ctrl+C or SIGTERM first tells the gateway to send it no more
requests, then finishes the ones it has (for up to 10s) and exits. Started again at the
same URL, it gets requests again. The admin port can do the same by hand for any
`-backend` or registered worker, and lists them with their requests in flight:

```
curl localhost:8090/backends
curl -X POST localhost:8090/drain -d '{"url": "http://localhost:9000"}'
curl -X POST localhost:8090/undrain -d '{"url": "http://localhost:9000"}'
```

The admin port has no login, so keep it off public networks.

### Model versions

With `-postgres-url` the admin port also keeps a list of the versions of each model, in
Postgres. The gateway creates its tables itself, and serves requests whether or not Postgres
is up:

```
go run ./cmd/gateway -admin-addr :8090 -postgres-url postgres://postgres@localhost:5432/postgres
curl localhost:8090/models -d '{"model": "minilm", "version": "v1", "artifact": "models/v1"}'
curl localhost:8090/models
```

Workers started with `-model` and `-model-version` report them when they register, and
`/backends` shows them.

To upgrade the workers of a model without dropping requests, use `rollout`. One worker at a
time, it drains the worker, runs the given command to replace it, and waits until the gateway
sees the new version healthy at the same URL:

```
go run ./cmd/rollout -admin http://localhost:8090 -model minilm -to v2 -- ./replace.sh
```

The command is yours to write. It finds the worker to replace in `BACKEND_URL` and what to
start in `MODEL` and `MODEL_VERSION`. The rollout stops at the first worker that fails or is
not ready within `-timeout` (default `1m`); run it again to go on from there.

To try a version on a share of the requests first, make it the canary, then start one or more
workers that report it:

```
curl localhost:8090/canary -d '{"model": "minilm", "version": "v2", "weight": 0.1}'
curl localhost:8090/canary
curl -X DELETE localhost:8090/canary
```

A request that fails on the canary is retried on the other workers. The canary is rolled back,
so it gets no more requests, once at least 5 of its requests failed in the last 30 seconds and
its error rate is more than `max_errors` (default `0.1`) above that of the other workers.
Posting it again gives it another chance. `DELETE` turns its workers into ordinary ones; do that
before upgrading the rest with `rollout`.

The registry tests need a Postgres server and are skipped unless `TEST_POSTGRES_URL` is set.

### Docker

To run the gateway with three fake workers (one of them slow) in Docker instead:

```
docker compose up --build
```

This also starts Prometheus on http://localhost:9090 and a Grafana dashboard on
http://localhost:3000/d/gateway. The gateway listens on port 8080. Set `GATEWAY_PORT`,
`PROMETHEUS_PORT` or `GRAFANA_PORT` to use other host ports. Compose also runs Redis;
set `GATEWAY_RATE_LIMIT` to a number of requests per second per client to turn on rate
limiting. The admin port is on http://localhost:8090 (`ADMIN_PORT`), with Postgres behind it.

To run two real embedding workers behind a second gateway on port 8081 (set
`MODEL_GATEWAY_PORT` to change it), add the `model` profile. Building the worker image
downloads the model:

```
docker compose --profile model up --build
```

To run twenty simulated LLM workers behind a gateway on port 8082 (`LLM_GATEWAY_PORT`), with
the pool described in `deploy/llm-pools.json`:

```
docker compose --profile llm up --build llm-gateway
curl -N localhost:8082/v1/completions -d '{"model": "sim", "prompt": "hello", "max_tokens": 20, "stream": true}'
```

The workers are [llm-d-inference-sim](https://github.com/llm-d/llm-d-inference-sim): they
answer with random text, at the speed and with the prompt cache set in `compose.yaml`.

### Load testing

Send requests at a fixed rate and print a summary with latency percentiles:

```
go run ./cmd/loadgen -url http://localhost:8080/embed -rate 100 -duration 10s
```

`-arrival poisson` spaces requests randomly instead of evenly, `-ramp-to` changes the
rate linearly from `-rate` to the given value over the run, and `-csv` writes one row per
request. `-seed` repeats the same arrival times and prompts in another run.

To load a pool of LLM workers, `-prefixes` sends streamed completions instead. Each prompt
starts with one of that many shared prefixes, like the system prompts of different
applications. `-prefix-words` sets their length, `-prefix-skew` makes some more popular
than others, and `-max-tokens` limits the answer. The time to the first byte is reported
next to the total latency:

```
go run ./cmd/loadgen -url http://localhost:8080/v1/completions -prefixes 20 -prefix-skew 1
```

Plot one or more CSV files (needs Python with matplotlib):

```
go run ./cmd/loadgen -rate 100 -ramp-to 1000 -duration 60s -arrival poisson -csv run.csv
python scripts/plot.py -o run.png run.csv
```

To see failover under load, `scripts/chaos.sh` (bash) runs fake workers on ports 9001 and
up and keeps killing one and restarting it. Start the gateway on the backend list it
prints and run loadgen against it. Options are listed at the top of the script:

```
scripts/chaos.sh -n 3 -e 8 -d 4 -t 60
```

## License

MIT
