FROM golang:1.27-alpine AS builder

WORKDIR /app
COPY go.mod go.sum ./
RUN go mod download

COPY . .
RUN CGO_ENABLED=0 GOOS=linux go build -ldflags="-s -w" -o /out/coordinator ./cmd/coordinator && \
    CGO_ENABLED=0 GOOS=linux go build -ldflags="-s -w" -o /out/shard ./cmd/shard && \
    CGO_ENABLED=0 GOOS=linux go build -ldflags="-s -w" -o /out/ops-agent ./cmd/ops-agent && \
    CGO_ENABLED=0 GOOS=linux go build -ldflags="-s -w" -o /out/mcp-server ./cmd/mcp-server && \
    CGO_ENABLED=0 GOOS=linux go build -ldflags="-s -w" -o /out/analyst-agent ./cmd/analyst-agent && \
    CGO_ENABLED=0 GOOS=linux go build -ldflags="-s -w" -o /out/autoscaler ./cmd/autoscaler

FROM alpine:3.20
RUN apk add --no-cache ca-certificates
COPY --from=builder /out/* /usr/local/bin/
WORKDIR /data
