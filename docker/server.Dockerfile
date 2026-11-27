# Rewind server + CLI (+ the benchmark load generator) + the debugger UI.
FROM node:24-bookworm-slim AS ui
WORKDIR /ui
COPY ui/package.json ui/package-lock.json ./
RUN npm ci --no-audit --no-fund
COPY ui/ ./
RUN npm run build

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
COPY --from=ui /ui/dist /usr/share/rewind/ui
ENV GRPC_ADDR=:7233 HTTP_ADDR=:7280 REWIND_ADDRESS=localhost:7233 UI_DIR=/usr/share/rewind/ui
EXPOSE 7233 7280
HEALTHCHECK --interval=2s --timeout=3s --retries=30 CMD ["rewind", "health"]
CMD ["rewind-server"]
