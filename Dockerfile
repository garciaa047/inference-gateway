FROM golang:1.22-alpine AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 go build -o /out/ ./cmd/gateway ./cmd/fakeworker

# The model and the ONNX Runtime library for the target platform. Kept in its
# own stage so the download is cached until fetchmodel changes.
FROM golang:1.22-alpine AS models
ARG TARGETARCH
WORKDIR /src
COPY go.mod go.sum ./
COPY cmd/fetchmodel cmd/fetchmodel
RUN go run ./cmd/fetchmodel -dir /models -platform linux/${TARGETARCH}

# The embedding worker needs cgo and glibc.
FROM golang:1.22-bookworm AS worker-build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=1 go build -o /out/worker ./cmd/worker

FROM debian:bookworm-slim AS worker
COPY --from=models /models /models
COPY --from=worker-build /out/worker /worker
USER 65534
ENTRYPOINT ["/worker", "-model-dir", "/models"]

FROM scratch AS fakeworker
COPY --from=build /out/fakeworker /fakeworker
USER 65534
ENTRYPOINT ["/fakeworker"]

FROM scratch AS gateway
COPY --from=build /out/gateway /gateway
USER 65534
ENTRYPOINT ["/gateway"]
