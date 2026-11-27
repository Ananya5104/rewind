# Rewind server + CLI (+ the benchmark load generator).
FROM golang:1.27-bookworm AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download
COPY gen gen
COPY internal internal
COPY cmd cmd
RUN CGO_ENABLED=0 go build -trimpath -o /out/rewind-server ./cmd/rewind-server \
 && CGO_ENABLED=0 go build -trimpath -o /out/rewind ./cmd/rewind \
 && CGO_ENABLED=0 go build -trimpath -o /out/loadgen ./cmd/loadgen

FROM debian:bookworm-slim
COPY --from=build /out/rewind-server /out/rewind /out/loadgen /usr/local/bin/
ENV GRPC_ADDR=:7233 HTTP_ADDR=:7280 REWIND_ADDRESS=localhost:7233
EXPOSE 7233 7280
HEALTHCHECK --interval=2s --timeout=3s --retries=30 CMD ["rewind", "health"]
CMD ["rewind-server"]
