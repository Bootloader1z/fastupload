# FastUpload — LAN Chunked File Transfer (Go)

High-performance chunked file transfer for LAN use. Supports 50GB+ files,
12 parallel connections, resume on interruption, and Docker deployment.

## Quick Start

### Local Development

```bash
# Start the server
go run ./cmd/server

# Upload a file (in another terminal)
go run ./cmd/client -file bigfile.bin -server http://localhost:8080 -workers 12
```

### Build Binaries

```bash
go build -o bin/server ./cmd/server
go build -o bin/client ./cmd/client
```

### Docker

```bash
docker build -t fastupload-server .
docker compose up -d
```

## Client Usage

```
client -file <path> [options]

Options:
  -file         Path to file to upload (required)
  -server       Server base URL (default: http://localhost:8080)
  -workers      Number of parallel upload workers (default: 12)
  -chunk-size   Chunk size in bytes (default: 16MB)
  -resume       Upload ID to resume a previous upload
  -retries      Max retries per chunk (default: 3)
```

## Resume Support

If a transfer is interrupted, the client prints the upload ID.
Resume with:

```bash
client -file bigfile.bin -server http://localhost:8080 -resume <upload-id>
```

## API Endpoints

| Method | Path | Purpose |
|--------|------|---------|
| POST | `/upload/init` | Start upload session |
| PUT | `/upload/{id}/chunk/{index}` | Upload one chunk |
| GET | `/upload/{id}/status` | Get received chunk indexes |
| POST | `/upload/{id}/complete` | Assemble and verify |
| DELETE | `/upload/{id}` | Cancel and clean up |
| GET | `/health` | Health check |

## Environment Variables (Server)

| Variable | Default | Description |
|----------|---------|-------------|
| `LISTEN_ADDR` | `:8080` | Listen address |
| `STORAGE_BACKEND` | `local` | Storage backend (`local` or `s3` future) |
| `CHUNKS_DIR` | `./data/chunks` | Temp chunk storage path |
| `FINAL_DIR` | `./data/final` | Final assembled file path |
| `MANIFEST_DIR` | `./data/manifests` | Session metadata path |

## Architecture

```
fastupload/
├── cmd/
│   ├── server/main.go    # HTTP server (5 endpoints)
│   └── client/main.go    # CLI upload client (worker pool)
├── internal/
│   ├── storage/
│   │   ├── storage.go    # Storage interface
│   │   └── local.go      # LocalStorage (disk)
│   └── chunk/
│       └── manifest.go   # Session metadata (JSON on disk)
├── data/
│   ├── chunks/           # Temporary chunk storage
│   ├── final/            # Assembled final files
│   └── manifests/        # Session metadata files
├── Dockerfile            # Multi-stage, <20MB image
├── docker-compose.yml    # Production deployment
└── go.mod
```

## Storage Interface

The `Storage` interface allows swapping backends without touching
server or client code:

```go
type Storage interface {
    WriteChunk(uploadID string, index int, data io.Reader) error
    HasChunk(uploadID string, index int) bool
    ReceivedChunks(uploadID string) ([]int, error)
    Assemble(uploadID string, totalChunks int, finalName string) (string, error)
    Cleanup(uploadID string) error
}
```

To add S3 support later, implement this interface using `minio-go`
and set `STORAGE_BACKEND=s3`.
