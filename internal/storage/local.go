package storage

import (
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
)

// LocalStorage implements Storage using the local filesystem.
// Chunks are stored at <chunksDir>/<uploadID>/<index>.
// Assembled files are written to <finalDir>/.
type LocalStorage struct {
	chunksDir string
	finalDir  string
}

// NewLocalStorage creates a LocalStorage rooted at the given directories.
// It ensures both directories exist.
func NewLocalStorage(chunksDir, finalDir string) (*LocalStorage, error) {
	for _, dir := range []string{chunksDir, finalDir} {
		if err := os.MkdirAll(dir, 0o755); err != nil {
			return nil, fmt.Errorf("create directory %s: %w", dir, err)
		}
	}
	return &LocalStorage{chunksDir: chunksDir, finalDir: finalDir}, nil
}

func (s *LocalStorage) chunkDir(uploadID string) string {
	return filepath.Join(s.chunksDir, uploadID)
}

func (s *LocalStorage) chunkPath(uploadID string, index int) string {
	return filepath.Join(s.chunkDir(uploadID), fmt.Sprintf("%06d", index))
}

// WriteChunk streams the chunk data to disk.
func (s *LocalStorage) WriteChunk(uploadID string, index int, data io.Reader) error {
	dir := s.chunkDir(uploadID)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return fmt.Errorf("create chunk dir: %w", err)
	}

	path := s.chunkPath(uploadID, index)
	tmp := path + ".tmp"

	f, err := os.Create(tmp)
	if err != nil {
		return fmt.Errorf("create chunk file: %w", err)
	}

	if _, err := io.Copy(f, data); err != nil {
		f.Close()
		os.Remove(tmp)
		return fmt.Errorf("write chunk data: %w", err)
	}

	if err := f.Sync(); err != nil {
		f.Close()
		os.Remove(tmp)
		return fmt.Errorf("sync chunk file: %w", err)
	}
	f.Close()

	if err := os.Rename(tmp, path); err != nil {
		os.Remove(tmp)
		return fmt.Errorf("rename chunk file: %w", err)
	}

	return nil
}

// HasChunk checks if a chunk file exists on disk.
func (s *LocalStorage) HasChunk(uploadID string, index int) bool {
	_, err := os.Stat(s.chunkPath(uploadID, index))
	return err == nil
}

// ReceivedChunks scans the chunk directory and returns sorted indexes.
func (s *LocalStorage) ReceivedChunks(uploadID string) ([]int, error) {
	dir := s.chunkDir(uploadID)
	entries, err := os.ReadDir(dir)
	if err != nil {
		if os.IsNotExist(err) {
			return nil, nil
		}
		return nil, fmt.Errorf("read chunk dir: %w", err)
	}

	var indexes []int
	for _, e := range entries {
		if e.IsDir() {
			continue
		}
		name := e.Name()
		// Skip temp files and metadata
		if strings.HasSuffix(name, ".tmp") || !isNumericName(name) {
			continue
		}
		idx, err := strconv.Atoi(name)
		if err != nil {
			continue
		}
		indexes = append(indexes, idx)
	}

	sort.Ints(indexes)
	return indexes, nil
}

// Assemble concatenates chunks 0..totalChunks-1 into a single file in finalDir.
func (s *LocalStorage) Assemble(uploadID string, totalChunks int, finalName string) (string, error) {
	finalPath := filepath.Join(s.finalDir, finalName)

	// Ensure unique filename
	finalPath = uniquePath(finalPath)

	out, err := os.Create(finalPath)
	if err != nil {
		return "", fmt.Errorf("create final file: %w", err)
	}
	defer out.Close()

	for i := 0; i < totalChunks; i++ {
		chunkFile := s.chunkPath(uploadID, i)
		if err := appendFile(out, chunkFile); err != nil {
			out.Close()
			os.Remove(finalPath)
			return "", fmt.Errorf("append chunk %d: %w", i, err)
		}
	}

	if err := out.Sync(); err != nil {
		return "", fmt.Errorf("sync final file: %w", err)
	}

	return finalPath, nil
}

// Cleanup removes the entire chunk directory for an upload.
func (s *LocalStorage) Cleanup(uploadID string) error {
	dir := s.chunkDir(uploadID)
	if err := os.RemoveAll(dir); err != nil {
		return fmt.Errorf("cleanup upload %s: %w", uploadID, err)
	}
	return nil
}

// appendFile copies the contents of src into dst.
func appendFile(dst *os.File, src string) error {
	f, err := os.Open(src)
	if err != nil {
		return err
	}
	defer f.Close()

	_, err = io.Copy(dst, f)
	return err
}

// isNumericName checks if a filename consists only of digits.
func isNumericName(name string) bool {
	for _, c := range name {
		if c < '0' || c > '9' {
			return false
		}
	}
	return len(name) > 0
}

// uniquePath appends _1, _2, etc. if the path already exists.
func uniquePath(path string) string {
	if _, err := os.Stat(path); os.IsNotExist(err) {
		return path
	}

	ext := filepath.Ext(path)
	base := strings.TrimSuffix(path, ext)

	for i := 1; ; i++ {
		candidate := fmt.Sprintf("%s_%d%s", base, i, ext)
		if _, err := os.Stat(candidate); os.IsNotExist(err) {
			return candidate
		}
	}
}
