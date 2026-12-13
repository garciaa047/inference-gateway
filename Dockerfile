FROM golang:1.22-alpine AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 go build -o /out/ ./cmd/gateway ./cmd/fakeworker

FROM scratch AS fakeworker
COPY --from=build /out/fakeworker /fakeworker
USER 65534
ENTRYPOINT ["/fakeworker"]

FROM scratch AS gateway
COPY --from=build /out/gateway /gateway
USER 65534
ENTRYPOINT ["/gateway"]
