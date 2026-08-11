package chunk

import (
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"sync"
	"time"
)

// Manifest tracks upload session metadata.
// It persists state to a JSON file so uploads survive server restarts.
type Manifest struct {
	mu       sync.RWMutex
	sessions map[string]*Session
	dataDir  string
}

// Session holds metadata for a single upload.
type Session struct {
	UploadID   string    `json:"upload_id"`
	Filename   string    `json:"filename"`
	FileSize   int64     `json:"file_size"`
	ChunkSize  int64     `json:"chunk_size"`
	TotalChunks int      `json:"total_chunks"`
	Checksum   string    `json:"checksum"` // SHA-256 of the complete file
	CreatedAt  time.Time `json:"created_at"`
	LastActive time.Time `json:"last_active"`
}

// NewManifest creates a Manifest that persists session data under dataDir.
func NewManifest(dataDir string) (*Manifest, error) {
	if err := os.MkdirAll(dataDir, 0o755); err != nil {
		return nil, fmt.Errorf("create manifest dir: %w", err)
	}

	m := &Manifest{
		sessions: make(map[string]*Session),
		dataDir:  dataDir,
	}

	// Load existing sessions from disk (resume support across restarts)
	if err := m.loadAll(); err != nil {
		return nil, fmt.Errorf("load manifests: %w", err)
	}

	return m, nil
}

// Create registers a new upload session.
func (m *Manifest) Create(s *Session) error {
	m.mu.Lock()
	defer m.mu.Unlock()

	s.CreatedAt = time.Now()
	s.LastActive = s.CreatedAt
	m.sessions[s.UploadID] = s

	return m.persist(s)
}

// Get returns the session for an uploadID, or nil if not found.
func (m *Manifest) Get(uploadID string) *Session {
	m.mu.RLock()
	defer m.mu.RUnlock()
	return m.sessions[uploadID]
}

// Touch updates the last-active timestamp.
func (m *Manifest) Touch(uploadID string) {
	m.mu.Lock()
	defer m.mu.Unlock()

	if s, ok := m.sessions[uploadID]; ok {
		s.LastActive = time.Now()
		_ = m.persist(s)
	}
}

// Delete removes a session from memory and disk.
func (m *Manifest) Delete(uploadID string) error {
	m.mu.Lock()
	defer m.mu.Unlock()

	delete(m.sessions, uploadID)
	path := m.sessionPath(uploadID)
	if err := os.Remove(path); err != nil && !os.IsNotExist(err) {
		return err
	}
	return nil
}

func (m *Manifest) sessionPath(uploadID string) string {
	return filepath.Join(m.dataDir, uploadID+".json")
}

func (m *Manifest) persist(s *Session) error {
	data, err := json.Marshal(s)
	if err != nil {
		return err
	}
	return os.WriteFile(m.sessionPath(s.UploadID), data, 0o644)
}

func (m *Manifest) loadAll() error {
	entries, err := os.ReadDir(m.dataDir)
	if err != nil {
		if os.IsNotExist(err) {
			return nil
		}
		return err
	}

	for _, e := range entries {
		if e.IsDir() || filepath.Ext(e.Name()) != ".json" {
			continue
		}

		data, err := os.ReadFile(filepath.Join(m.dataDir, e.Name()))
		if err != nil {
			continue
		}

		var s Session
		if err := json.Unmarshal(data, &s); err != nil {
			continue
		}

		m.sessions[s.UploadID] = &s
	}

	return nil
}
