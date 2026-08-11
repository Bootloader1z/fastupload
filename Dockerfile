# syntax=docker/dockerfile:1
# =====================================================================
# FastUpload Server - Multi-stage build
# Target: <20MB final image with static binary
# =====================================================================

# --- Build stage ---
FROM golang:1.22-alpine AS builder

RUN apk add --no-cache ca-certificates git

WORKDIR /src
COPY go.mod go.sum ./
RUN go mod download

COPY . .

# Build static binaries (CGO disabled for scratch/distroless)
RUN CGO_ENABLED=0 GOOS=linux go build -ldflags="-s -w" -o /out/server ./cmd/server
RUN CGO_ENABLED=0 GOOS=linux go build -ldflags="-s -w" -o /out/client ./cmd/client

# --- Final stage ---
FROM gcr.io/distroless/static:nonroot

COPY --from=builder /out/server /server

# Data directories (will be mounted as volumes)
VOLUME ["/data"]

# Non-root user (65534:65534 is "nobody" in distroless)
USER nonroot:nonroot

EXPOSE 8080

ENTRYPOINT ["/server"]
