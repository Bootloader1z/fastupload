package main

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"io/fs"
	"log"
	"mime"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"fastupload/internal/chunk"
	"fastupload/internal/storage"
	"fastupload/web"

	"github.com/google/uuid"
)

// Config holds server configuration from environment variables.
type Config struct {
	Addr           string
	StorageBackend string
	ChunksDir      string
	FinalDir       string
	ManifestDir    string
	MaxChunkSize   int64
}

func loadConfig() Config {
	cfg := Config{
		Addr:           envOrDefault("LISTEN_ADDR", ":8080"),
		StorageBackend: envOrDefault("STORAGE_BACKEND", "local"),
		ChunksDir:      envOrDefault("CHUNKS_DIR", "./data/chunks"),
		FinalDir:       envOrDefault("FINAL_DIR", "./data/final"),
		ManifestDir:    envOrDefault("MANIFEST_DIR", "./data/manifests"),
		MaxChunkSize:   64 * 1024 * 1024, // 64MB max per chunk request
	}
	return cfg
}

func envOrDefault(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}

// uploadLocks provides per-upload mutex to coordinate concurrent chunk writes.
type uploadLocks struct {
	mu    sync.Mutex
	locks map[string]*sync.Mutex
}

func newUploadLocks() *uploadLocks {
	return &uploadLocks{locks: make(map[string]*sync.Mutex)}
}

func (ul *uploadLocks) get(uploadID string) *sync.Mutex {
	ul.mu.Lock()
	defer ul.mu.Unlock()
	if _, ok := ul.locks[uploadID]; !ok {
		ul.locks[uploadID] = &sync.Mutex{}
	}
	return ul.locks[uploadID]
}

func (ul *uploadLocks) remove(uploadID string) {
	ul.mu.Lock()
	defer ul.mu.Unlock()
	delete(ul.locks, uploadID)
}

func main() {
	cfg := loadConfig()

	// Initialize storage backend
	var store storage.Storage
	switch cfg.StorageBackend {
	case "local":
		s, err := storage.NewLocalStorage(cfg.ChunksDir, cfg.FinalDir)
		if err != nil {
			log.Fatalf("Failed to init local storage: %v", err)
		}
		store = s
	case "s3":
		log.Fatal("S3 backend not yet implemented. Set STORAGE_BACKEND=local")
	default:
		log.Fatalf("Unknown storage backend: %s", cfg.StorageBackend)
	}

	// Initialize manifest
	manifest, err := chunk.NewManifest(cfg.ManifestDir)
	if err != nil {
		log.Fatalf("Failed to init manifest: %v", err)
	}

	locks := newUploadLocks()

	// Build handler
	mux := http.NewServeMux()

	srv := &server{
		store:    store,
		manifest: manifest,
		locks:    locks,
		cfg:      cfg,
	}

	mux.HandleFunc("POST /upload/init", srv.handleInit)
	mux.HandleFunc("PUT /upload/{uploadID}/chunk/{index}", srv.handleChunk)
	mux.HandleFunc("GET /upload/{uploadID}/status", srv.handleStatus)
	mux.HandleFunc("POST /upload/{uploadID}/complete", srv.handleComplete)
	mux.HandleFunc("DELETE /upload/{uploadID}", srv.handleCancel)

	// Health check
	mux.HandleFunc("GET /health", func(w http.ResponseWriter, r *http.Request) {
		w.WriteHeader(http.StatusOK)
		w.Write([]byte(`{"status":"ok"}`))
	})

	// File listing API
	mux.HandleFunc("GET /files", srv.handleListFiles)

	// File download
	mux.HandleFunc("GET /files/download/{filename}", srv.handleDownload)

	// Static web UI (embedded)
	staticFS, _ := fs.Sub(web.StaticFiles, "static")
	fileServer := http.FileServer(http.FS(staticFS))
	mux.Handle("GET /static/", http.StripPrefix("/static/", fileServer))

	// Root serves the web UI
	mux.HandleFunc("GET /", func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/" {
			http.NotFound(w, r)
			return
		}
		data, err := fs.ReadFile(staticFS, "index.html")
		if err != nil {
			http.Error(w, "not found", 404)
			return
		}
		w.Header().Set("Content-Type", "text/html; charset=utf-8")
		w.Write(data)
	})

	httpServer := &http.Server{
		Addr:              cfg.Addr,
		Handler:           mux,
		ReadHeaderTimeout: 10 * time.Second,
		IdleTimeout:       120 * time.Second,
		MaxHeaderBytes:    1 << 20, // 1MB
	}

	// Graceful shutdown
	done := make(chan struct{})
	go func() {
		sigCh := make(chan os.Signal, 1)
		signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)
		<-sigCh

		log.Println("Shutting down gracefully...")
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()

		if err := httpServer.Shutdown(ctx); err != nil {
			log.Printf("HTTP shutdown error: %v", err)
		}
		close(done)
	}()

	log.Printf("FastUpload server listening on %s (storage=%s)", cfg.Addr, cfg.StorageBackend)
	if err := httpServer.ListenAndServe(); err != http.ErrServerClosed {
		log.Fatalf("HTTP server error: %v", err)
	}

	<-done
	log.Println("Server stopped.")
}

type server struct {
	store    storage.Storage
	manifest *chunk.Manifest
	locks    *uploadLocks
	cfg      Config
}

// --- POST /upload/init ---

type initRequest struct {
	Filename    string `json:"filename"`
	FileSize    int64  `json:"size"`
	ChunkSize   int64  `json:"chunk_size"`
	TotalChunks int    `json:"total_chunks"`
	Checksum    string `json:"checksum"` // SHA-256 hex of entire file
}

type initResponse struct {
	UploadID string `json:"upload_id"`
	Message  string `json:"message"`
}

func (s *server) handleInit(w http.ResponseWriter, r *http.Request) {
	var req initRequest
	if err := json.NewDecoder(io.LimitReader(r.Body, 1<<20)).Decode(&req); err != nil {
		jsonError(w, http.StatusBadRequest, "invalid request body")
		return
	}

	if req.Filename == "" || req.FileSize <= 0 || req.TotalChunks <= 0 || req.ChunkSize <= 0 {
		jsonError(w, http.StatusBadRequest, "missing required fields")
		return
	}

	if req.Checksum == "" || len(req.Checksum) != 64 {
		jsonError(w, http.StatusBadRequest, "checksum must be a 64-char SHA-256 hex string")
		return
	}

	// Sanitize filename
	safeName := sanitizeFilename(req.Filename)

	uploadID := uuid.New().String()

	session := &chunk.Session{
		UploadID:    uploadID,
		Filename:    safeName,
		FileSize:    req.FileSize,
		ChunkSize:   req.ChunkSize,
		TotalChunks: req.TotalChunks,
		Checksum:    strings.ToLower(req.Checksum),
	}

	if err := s.manifest.Create(session); err != nil {
		log.Printf("manifest create error: %v", err)
		jsonError(w, http.StatusInternalServerError, "failed to create session")
		return
	}

	jsonResp(w, http.StatusCreated, initResponse{
		UploadID: uploadID,
		Message:  "upload session created",
	})
}

// --- PUT /upload/{uploadID}/chunk/{index} ---

func (s *server) handleChunk(w http.ResponseWriter, r *http.Request) {
	uploadID := r.PathValue("uploadID")
	indexStr := r.PathValue("index")

	session := s.manifest.Get(uploadID)
	if session == nil {
		jsonError(w, http.StatusNotFound, "upload session not found")
		return
	}

	index, err := strconv.Atoi(indexStr)
	if err != nil || index < 0 || index >= session.TotalChunks {
		jsonError(w, http.StatusBadRequest, "invalid chunk index")
		return
	}

	// Enforce max body size
	r.Body = http.MaxBytesReader(w, r.Body, s.cfg.MaxChunkSize)

	// Read chunk into a temp buffer and verify checksum
	expectedChecksum := r.Header.Get("X-Chunk-Checksum")
	if expectedChecksum == "" {
		jsonError(w, http.StatusBadRequest, "X-Chunk-Checksum header required")
		return
	}

	// Stream body through SHA-256 hasher while writing to storage
	hasher := sha256.New()
	body := io.TeeReader(r.Body, hasher)

	// Per-upload lock ensures chunk directory creation is safe
	lock := s.locks.get(uploadID)
	lock.Lock()
	err = s.store.WriteChunk(uploadID, index, body)
	lock.Unlock()

	if err != nil {
		log.Printf("write chunk error (upload=%s, chunk=%d): %v", uploadID, index, err)
		jsonError(w, http.StatusInternalServerError, "failed to write chunk")
		return
	}

	// Verify checksum
	actualChecksum := hex.EncodeToString(hasher.Sum(nil))
	if !strings.EqualFold(actualChecksum, expectedChecksum) {
		// Remove the bad chunk
		_ = s.store.Cleanup(uploadID) // cleanup just this chunk would be better but removing session-level is safer
		jsonError(w, http.StatusConflict, fmt.Sprintf("checksum mismatch: expected %s, got %s", expectedChecksum, actualChecksum))
		return
	}

	s.manifest.Touch(uploadID)

	jsonResp(w, http.StatusOK, map[string]interface{}{
		"message": "chunk accepted",
		"index":   index,
	})
}

// --- GET /upload/{uploadID}/status ---

func (s *server) handleStatus(w http.ResponseWriter, r *http.Request) {
	uploadID := r.PathValue("uploadID")

	session := s.manifest.Get(uploadID)
	if session == nil {
		jsonError(w, http.StatusNotFound, "upload session not found")
		return
	}

	received, err := s.store.ReceivedChunks(uploadID)
	if err != nil {
		log.Printf("received chunks error: %v", err)
		jsonError(w, http.StatusInternalServerError, "failed to get status")
		return
	}

	jsonResp(w, http.StatusOK, map[string]interface{}{
		"upload_id":    uploadID,
		"filename":     session.Filename,
		"total_chunks": session.TotalChunks,
		"received":     received,
	})
}

// --- POST /upload/{uploadID}/complete ---

func (s *server) handleComplete(w http.ResponseWriter, r *http.Request) {
	uploadID := r.PathValue("uploadID")

	session := s.manifest.Get(uploadID)
	if session == nil {
		jsonError(w, http.StatusNotFound, "upload session not found")
		return
	}

	// Verify all chunks are present
	received, err := s.store.ReceivedChunks(uploadID)
	if err != nil {
		jsonError(w, http.StatusInternalServerError, "failed to check chunks")
		return
	}

	if len(received) != session.TotalChunks {
		jsonError(w, http.StatusBadRequest, fmt.Sprintf(
			"incomplete: received %d/%d chunks", len(received), session.TotalChunks))
		return
	}

	// Assemble
	lock := s.locks.get(uploadID)
	lock.Lock()
	finalPath, err := s.store.Assemble(uploadID, session.TotalChunks, session.Filename)
	lock.Unlock()

	if err != nil {
		log.Printf("assemble error: %v", err)
		jsonError(w, http.StatusInternalServerError, "failed to assemble file")
		return
	}

	// Verify final file checksum
	actualChecksum, err := fileSHA256(finalPath)
	if err != nil {
		os.Remove(finalPath)
		jsonError(w, http.StatusInternalServerError, "failed to verify final checksum")
		return
	}

	if !strings.EqualFold(actualChecksum, session.Checksum) {
		os.Remove(finalPath)
		jsonError(w, http.StatusConflict, fmt.Sprintf(
			"final checksum mismatch: expected %s, got %s", session.Checksum, actualChecksum))
		return
	}

	// Cleanup chunks and manifest
	_ = s.store.Cleanup(uploadID)
	_ = s.manifest.Delete(uploadID)
	s.locks.remove(uploadID)

	jsonResp(w, http.StatusOK, map[string]interface{}{
		"message":  "upload complete",
		"path":     finalPath,
		"checksum": actualChecksum,
	})
}

// --- DELETE /upload/{uploadID} ---

func (s *server) handleCancel(w http.ResponseWriter, r *http.Request) {
	uploadID := r.PathValue("uploadID")

	session := s.manifest.Get(uploadID)
	if session == nil {
		jsonError(w, http.StatusNotFound, "upload session not found")
		return
	}

	_ = s.store.Cleanup(uploadID)
	_ = s.manifest.Delete(uploadID)
	s.locks.remove(uploadID)

	jsonResp(w, http.StatusOK, map[string]interface{}{
		"message": "upload cancelled and cleaned up",
	})
}

// --- Helpers ---

func jsonResp(w http.ResponseWriter, code int, data interface{}) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	json.NewEncoder(w).Encode(data)
}

func jsonError(w http.ResponseWriter, code int, msg string) {
	jsonResp(w, code, map[string]string{"error": msg})
}

func fileSHA256(path string) (string, error) {
	f, err := os.Open(path)
	if err != nil {
		return "", err
	}
	defer f.Close()

	h := sha256.New()
	if _, err := io.Copy(h, f); err != nil {
		return "", err
	}
	return hex.EncodeToString(h.Sum(nil)), nil
}

func sanitizeFilename(name string) string {
	// Take only the base name
	name = filepath.Base(name)
	// Remove null bytes and control characters
	var clean strings.Builder
	for _, r := range name {
		if r < 32 || r == 127 {
			continue
		}
		// Replace path-unsafe chars
		switch r {
		case '<', '>', ':', '"', '/', '\\', '|', '?', '*':
			clean.WriteRune('_')
		default:
			clean.WriteRune(r)
		}
	}

	result := clean.String()
	if result == "" || result == "." || result == ".." {
		result = "unnamed"
	}

	// Limit length
	if len(result) > 255 {
		ext := filepath.Ext(result)
		base := strings.TrimSuffix(result, ext)
		result = base[:250-len(ext)] + ext
	}

	return result
}

// --- GET /files ---

type fileEntry struct {
	Name     string `json:"name"`
	Size     int64  `json:"size"`
	Modified string `json:"modified"`
}

func (s *server) handleListFiles(w http.ResponseWriter, r *http.Request) {
	var files []fileEntry
	var totalSize int64

	entries, err := os.ReadDir(s.cfg.FinalDir)
	if err != nil && !os.IsNotExist(err) {
		jsonError(w, http.StatusInternalServerError, "failed to list files")
		return
	}

	for _, e := range entries {
		if e.IsDir() {
			continue
		}
		info, err := e.Info()
		if err != nil {
			continue
		}
		files = append(files, fileEntry{
			Name:     e.Name(),
			Size:     info.Size(),
			Modified: info.ModTime().Format("2006-01-02 15:04"),
		})
		totalSize += info.Size()
	}

	// Sort by modified date descending
	sort.Slice(files, func(i, j int) bool {
		return files[i].Modified > files[j].Modified
	})

	jsonResp(w, http.StatusOK, map[string]interface{}{
		"files":      files,
		"total_size": totalSize,
		"count":      len(files),
	})
}

// --- GET /files/download/{filename} ---

func (s *server) handleDownload(w http.ResponseWriter, r *http.Request) {
	filename := r.PathValue("filename")
	if filename == "" {
		http.Error(w, "filename required", http.StatusBadRequest)
		return
	}

	// Sanitize to prevent path traversal
	safeName := filepath.Base(filename)
	filePath := filepath.Join(s.cfg.FinalDir, safeName)

	// Verify the file exists and is within finalDir
	absPath, err := filepath.Abs(filePath)
	if err != nil {
		http.Error(w, "invalid path", http.StatusBadRequest)
		return
	}
	absFinal, _ := filepath.Abs(s.cfg.FinalDir)
	if !strings.HasPrefix(absPath, absFinal) {
		http.Error(w, "access denied", http.StatusForbidden)
		return
	}

	info, err := os.Stat(absPath)
	if err != nil || info.IsDir() {
		http.Error(w, "file not found", http.StatusNotFound)
		return
	}

	// Detect content type
	ext := filepath.Ext(safeName)
	contentType := mime.TypeByExtension(ext)
	if contentType == "" {
		contentType = "application/octet-stream"
	}

	w.Header().Set("Content-Type", contentType)
	w.Header().Set("Content-Disposition", fmt.Sprintf(`attachment; filename="%s"`, safeName))
	w.Header().Set("Content-Length", strconv.FormatInt(info.Size(), 10))

	f, err := os.Open(absPath)
	if err != nil {
		http.Error(w, "cannot read file", http.StatusInternalServerError)
		return
	}
	defer f.Close()

	http.ServeContent(w, r, safeName, info.ModTime(), f)
}
