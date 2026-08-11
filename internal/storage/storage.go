package storage

import "io"

// Storage defines the interface for chunk persistence and file assembly.
// Implementations must be safe for concurrent use by multiple goroutines.
type Storage interface {
	// WriteChunk persists a single chunk for the given upload session.
	// data is the raw chunk bytes reader; the implementation streams it to storage.
	WriteChunk(uploadID string, index int, data io.Reader) error

	// HasChunk reports whether a specific chunk has already been stored.
	HasChunk(uploadID string, index int) bool

	// ReceivedChunks returns the sorted list of chunk indexes already stored
	// for a given upload session.
	ReceivedChunks(uploadID string) ([]int, error)

	// Assemble concatenates all chunks (0..totalChunks-1) into the final file.
	// Returns the path to the assembled file.
	Assemble(uploadID string, totalChunks int, finalName string) (string, error)

	// Cleanup removes all temporary chunk data for an upload session.
	Cleanup(uploadID string) error
}
