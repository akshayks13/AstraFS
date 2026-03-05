package storage

import (
	"crypto/sha256"
	"fmt"
	"io"
	"os"
	"path/filepath"
)

// ChunkStore manages chunk storage on disk.
type ChunkStore struct {
	DataDir   string
	ChunkSize int
}

// NewChunkStore creates a ChunkStore and ensures directories exist.
func NewChunkStore(dataDir string, chunkSize int) (*ChunkStore, error) {
	chunksDir := filepath.Join(dataDir, "chunks")
	tmpDir := filepath.Join(dataDir, "tmp")

	if err := os.MkdirAll(chunksDir, 0755); err != nil {
		return nil, fmt.Errorf("create chunks dir: %w", err)
	}
	if err := os.MkdirAll(tmpDir, 0755); err != nil {
		return nil, fmt.Errorf("create tmp dir: %w", err)
	}

	return &ChunkStore{
		DataDir:   dataDir,
		ChunkSize: chunkSize,
	}, nil
}

// ChunkInfo describes a chunk produced from splitting a file.
type ChunkInfo struct {
	ChunkID string
	Data    []byte
	Index   int
}

// SplitFile reads from reader and splits into fixed-size chunks.
// Returns a list of ChunkInfo with deterministic chunk IDs.
func (cs *ChunkStore) SplitFile(fileName string, reader io.Reader) ([]ChunkInfo, error) {
	var chunks []ChunkInfo
	buf := make([]byte, cs.ChunkSize)
	index := 0

	for {
		n, err := reader.Read(buf)
		if n > 0 {
			data := make([]byte, n)
			copy(data, buf[:n])

			// Generate chunk ID from hash of fileName + index
			hash := sha256.Sum256([]byte(fmt.Sprintf("%s-%d", fileName, index)))
			chunkID := fmt.Sprintf("%x", hash[:8])

			chunks = append(chunks, ChunkInfo{
				ChunkID: chunkID,
				Data:    data,
				Index:   index,
			})
			index++
		}
		if err == io.EOF {
			break
		}
		if err != nil {
			return nil, fmt.Errorf("read file: %w", err)
		}
	}

	return chunks, nil
}

// StoreChunkTemp writes a chunk to the temporary directory (replication prepare phase).
func (cs *ChunkStore) StoreChunkTemp(txnID, chunkID string, data []byte) error {
	dir := filepath.Join(cs.DataDir, "tmp", txnID)
	if err := os.MkdirAll(dir, 0755); err != nil {
		return fmt.Errorf("create txn tmp dir: %w", err)
	}
	path := filepath.Join(dir, chunkID)
	return os.WriteFile(path, data, 0644)
}

// CommitChunk moves a chunk from temporary to permanent storage (replication commit phase).
func (cs *ChunkStore) CommitChunk(txnID, chunkID string) error {
	tmpPath := filepath.Join(cs.DataDir, "tmp", txnID, chunkID)
	finalPath := filepath.Join(cs.DataDir, "chunks", chunkID)

	// Read from temp and write to final
	data, err := os.ReadFile(tmpPath)
	if err != nil {
		return fmt.Errorf("read temp chunk: %w", err)
	}
	if err := os.WriteFile(finalPath, data, 0644); err != nil {
		return fmt.Errorf("write final chunk: %w", err)
	}

	// Clean up temp
	_ = os.Remove(tmpPath)
	// Try to remove txn dir if empty
	_ = os.Remove(filepath.Join(cs.DataDir, "tmp", txnID))

	return nil
}

// RollbackChunk deletes a temporary chunk (replication abort phase).
func (cs *ChunkStore) RollbackChunk(txnID, chunkID string) error {
	tmpPath := filepath.Join(cs.DataDir, "tmp", txnID, chunkID)
	_ = os.Remove(tmpPath)
	_ = os.Remove(filepath.Join(cs.DataDir, "tmp", txnID))
	return nil
}

// GetChunk reads a chunk from permanent storage.
func (cs *ChunkStore) GetChunk(chunkID string) ([]byte, error) {
	path := filepath.Join(cs.DataDir, "chunks", chunkID)
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("read chunk %s: %w", chunkID, err)
	}
	return data, nil
}

// DeleteChunk removes a chunk from permanent storage.
func (cs *ChunkStore) DeleteChunk(chunkID string) error {
	path := filepath.Join(cs.DataDir, "chunks", chunkID)
	return os.Remove(path)
}

// HasChunk checks if a chunk exists in permanent storage.
func (cs *ChunkStore) HasChunk(chunkID string) bool {
	path := filepath.Join(cs.DataDir, "chunks", chunkID)
	_, err := os.Stat(path)
	return err == nil
}

// StoreChunkDirect stores a chunk directly to permanent storage (skips replication phases).
func (cs *ChunkStore) StoreChunkDirect(chunkID string, data []byte) error {
	path := filepath.Join(cs.DataDir, "chunks", chunkID)
	return os.WriteFile(path, data, 0644)
}

// ChunkOnDisk represents a chunk stored on this node's disk.
type ChunkOnDisk struct {
	ChunkID string `json:"chunkId"`
	Size    int64  `json:"size"`
}

// ListChunks returns all chunks stored on this node with their sizes.
func (cs *ChunkStore) ListChunks() ([]ChunkOnDisk, error) {
	chunksDir := filepath.Join(cs.DataDir, "chunks")
	entries, err := os.ReadDir(chunksDir)
	if err != nil {
		return nil, fmt.Errorf("read chunks dir: %w", err)
	}

	result := make([]ChunkOnDisk, 0, len(entries))
	for _, entry := range entries {
		if entry.IsDir() {
			continue
		}
		info, err := entry.Info()
		if err != nil {
			continue
		}
		result = append(result, ChunkOnDisk{
			ChunkID: entry.Name(),
			Size:    info.Size(),
		})
	}
	return result, nil
}

// GetChunkSize returns the size of a chunk in bytes.
func (cs *ChunkStore) GetChunkSize(chunkID string) (int64, error) {
	path := filepath.Join(cs.DataDir, "chunks", chunkID)
	info, err := os.Stat(path)
	if err != nil {
		return 0, err
	}
	return info.Size(), nil
}
