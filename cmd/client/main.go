package main

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"net/http"
	"os"
	"sync"
	"sync/atomic"
	"time"
)

const defaultChunkSize = 16 * 1024 * 1024 // 16MB

func main() {
	filePath := flag.String("file", "", "path to file to upload (required)")
	serverURL := flag.String("server", "http://localhost:8080", "server base URL")
	workers := flag.Int("workers", 12, "number of parallel upload workers")
	chunkSize := flag.Int64("chunk-size", defaultChunkSize, "chunk size in bytes")
	resumeID := flag.String("resume", "", "upload ID to resume (optional)")
	maxRetries := flag.Int("retries", 3, "max retries per chunk")
	flag.Parse()

	if *filePath == "" {
		fmt.Fprintln(os.Stderr, "Usage: client -file <path> [-server URL] [-workers N]")
		flag.PrintDefaults()
		os.Exit(1)
	}

	f, err := os.Open(*filePath)
	if err != nil {
		fatal("open file: %v", err)
	}
	defer f.Close()

	info, err := f.Stat()
	if err != nil {
		fatal("stat file: %v", err)
	}

	fileSize := info.Size()
	totalChunks := int((fileSize + *chunkSize - 1) / *chunkSize)
	fileName := info.Name()

	fmt.Printf("File: %s (%s)\n", fileName, formatBytes(fileSize))
	fmt.Printf("Chunks: %d x %s (last chunk may be smaller)\n", totalChunks, formatBytes(*chunkSize))
	fmt.Printf("Workers: %d\n", *workers)
	fmt.Println()

	// Compute file SHA-256
	fmt.Print("Computing file checksum... ")
	checksum, err := computeFileChecksum(*filePath)
	if err != nil {
		fatal("checksum: %v", err)
	}
	fmt.Printf("%s\n\n", checksum[:16]+"...")

	client := &http.Client{
		Timeout: 5 * time.Minute, // per-request timeout
	}

	var uploadID string
	var skipChunks map[int]bool

	if *resumeID != "" {
		// Resume mode: check status
		uploadID = *resumeID
		fmt.Printf("Resuming upload %s...\n", uploadID)
		received, err := getStatus(client, *serverURL, uploadID)
		if err != nil {
			fatal("get status: %v", err)
		}
		skipChunks = make(map[int]bool, len(received))
		for _, idx := range received {
			skipChunks[idx] = true
		}
		fmt.Printf("Server has %d/%d chunks, uploading remaining %d\n\n",
			len(received), totalChunks, totalChunks-len(received))
	} else {
		// Init new upload
		uploadID, err = initUpload(client, *serverURL, fileName, fileSize, *chunkSize, totalChunks, checksum)
		if err != nil {
			fatal("init upload: %v", err)
		}
		fmt.Printf("Upload ID: %s\n\n", uploadID)
		skipChunks = make(map[int]bool)
	}

	// Build work queue
	chunkCh := make(chan int, totalChunks)
	for i := 0; i < totalChunks; i++ {
		if !skipChunks[i] {
			chunkCh <- i
		}
	}
	close(chunkCh)

	// Progress tracking
	var completed atomic.Int64
	completed.Store(int64(len(skipChunks)))
	startTime := time.Now()
	var totalBytes atomic.Int64

	// Worker pool
	var wg sync.WaitGroup
	errCh := make(chan error, *workers)

	for w := 0; w < *workers; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for idx := range chunkCh {
				offset := int64(idx) * *chunkSize
				size := *chunkSize
				if offset+size > fileSize {
					size = fileSize - offset
				}

				err := uploadChunkWithRetry(client, *serverURL, uploadID, *filePath, idx, offset, size, *maxRetries)
				if err != nil {
					errCh <- fmt.Errorf("chunk %d: %w", idx, err)
					return
				}

				totalBytes.Add(size)
				done := completed.Add(1)

				// Progress
				elapsed := time.Since(startTime).Seconds()
				speed := float64(totalBytes.Load()) / elapsed
				fmt.Printf("\r  [%d/%d] chunks | %s/s | elapsed %s    ",
					done, totalChunks, formatBytes(int64(speed)), formatDuration(time.Since(startTime)))
			}
		}()
	}

	wg.Wait()
	close(errCh)

	// Check for errors
	if err := <-errCh; err != nil {
		fmt.Printf("\n\nUpload failed: %v\n", err)
		fmt.Printf("Resume with: client -file %s -server %s -resume %s\n", *filePath, *serverURL, uploadID)
		os.Exit(1)
	}

	fmt.Printf("\n\nAll chunks uploaded. Completing...\n")

	// Complete
	result, err := completeUpload(client, *serverURL, uploadID)
	if err != nil {
		fatal("complete: %v", err)
	}

	elapsed := time.Since(startTime)
	avgSpeed := float64(fileSize) / elapsed.Seconds()

	fmt.Printf("\nUpload complete!\n")
	fmt.Printf("  File: %s\n", result.Path)
	fmt.Printf("  Checksum: %s\n", result.Checksum)
	fmt.Printf("  Time: %s\n", formatDuration(elapsed))
	fmt.Printf("  Avg speed: %s/s\n", formatBytes(int64(avgSpeed)))
}

// --- API calls ---

func initUpload(client *http.Client, baseURL, filename string, size, chunkSize int64, totalChunks int, checksum string) (string, error) {
	body, _ := json.Marshal(map[string]interface{}{
		"filename":     filename,
		"size":         size,
		"chunk_size":   chunkSize,
		"total_chunks": totalChunks,
		"checksum":     checksum,
	})

	resp, err := client.Post(baseURL+"/upload/init", "application/json", bytes.NewReader(body))
	if err != nil {
		return "", err
	}
	defer resp.Body.Close()

	var result struct {
		UploadID string `json:"upload_id"`
		Error    string `json:"error"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&result); err != nil {
		return "", err
	}
	if resp.StatusCode != http.StatusCreated {
		return "", fmt.Errorf("server: %s", result.Error)
	}
	return result.UploadID, nil
}

func getStatus(client *http.Client, baseURL, uploadID string) ([]int, error) {
	resp, err := client.Get(baseURL + "/upload/" + uploadID + "/status")
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()

	var result struct {
		Received []int  `json:"received"`
		Error    string `json:"error"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&result); err != nil {
		return nil, err
	}
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("server: %s", result.Error)
	}
	return result.Received, nil
}

func uploadChunkWithRetry(client *http.Client, baseURL, uploadID, filePath string, index int, offset, size int64, maxRetries int) error {
	var lastErr error
	for attempt := 0; attempt <= maxRetries; attempt++ {
		if attempt > 0 {
			time.Sleep(time.Duration(attempt) * time.Second) // linear backoff
		}

		lastErr = uploadChunk(client, baseURL, uploadID, filePath, index, offset, size)
		if lastErr == nil {
			return nil
		}
	}
	return fmt.Errorf("after %d attempts: %w", maxRetries+1, lastErr)
}

func uploadChunk(client *http.Client, baseURL, uploadID, filePath string, index int, offset, size int64) error {
	// Open file and seek to chunk offset
	f, err := os.Open(filePath)
	if err != nil {
		return err
	}
	defer f.Close()

	if _, err := f.Seek(offset, io.SeekStart); err != nil {
		return err
	}

	// Read chunk and compute checksum
	chunkData := make([]byte, size)
	if _, err := io.ReadFull(f, chunkData); err != nil {
		return fmt.Errorf("read chunk: %w", err)
	}

	hasher := sha256.New()
	hasher.Write(chunkData)
	chunkChecksum := hex.EncodeToString(hasher.Sum(nil))

	url := fmt.Sprintf("%s/upload/%s/chunk/%d", baseURL, uploadID, index)

	req, err := http.NewRequest(http.MethodPut, url, bytes.NewReader(chunkData))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/octet-stream")
	req.Header.Set("X-Chunk-Checksum", chunkChecksum)
	req.ContentLength = size

	resp, err := client.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		var errResp struct {
			Error string `json:"error"`
		}
		json.NewDecoder(resp.Body).Decode(&errResp)
		return fmt.Errorf("HTTP %d: %s", resp.StatusCode, errResp.Error)
	}

	return nil
}

type completeResult struct {
	Path     string `json:"path"`
	Checksum string `json:"checksum"`
}

func completeUpload(client *http.Client, baseURL, uploadID string) (*completeResult, error) {
	resp, err := client.Post(baseURL+"/upload/"+uploadID+"/complete", "application/json", nil)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()

	var result struct {
		Path     string `json:"path"`
		Checksum string `json:"checksum"`
		Error    string `json:"error"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&result); err != nil {
		return nil, err
	}
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("server: %s", result.Error)
	}
	return &completeResult{Path: result.Path, Checksum: result.Checksum}, nil
}

// --- Utilities ---

func computeFileChecksum(path string) (string, error) {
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

func formatBytes(b int64) string {
	const unit = 1024
	if b < unit {
		return fmt.Sprintf("%d B", b)
	}
	div, exp := int64(unit), 0
	for n := b / unit; n >= unit; n /= unit {
		div *= unit
		exp++
	}
	return fmt.Sprintf("%.1f %s", float64(b)/float64(div), []string{"KB", "MB", "GB", "TB"}[exp])
}

func formatDuration(d time.Duration) string {
	d = d.Round(time.Second)
	h := d / time.Hour
	d -= h * time.Hour
	m := d / time.Minute
	d -= m * time.Minute
	s := d / time.Second
	if h > 0 {
		return fmt.Sprintf("%dh%dm%ds", h, m, s)
	}
	if m > 0 {
		return fmt.Sprintf("%dm%ds", m, s)
	}
	return fmt.Sprintf("%ds", s)
}

func fatal(format string, args ...interface{}) {
	fmt.Fprintf(os.Stderr, "ERROR: "+format+"\n", args...)
	os.Exit(1)
}
