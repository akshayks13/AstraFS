package storage

import (
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"

	"astrafs/internal/durable"
)

// ChunkStore manages chunk storage on disk.
type ChunkStore struct {
	DataDir   string
	ChunkSize int
}

// NewChunkStore creates a ChunkStore and ensures directories exist.
func NewChunkStore(dataDir string, chunkSize int) (*ChunkStore, error) {
	if chunkSize <= 0 {
		return nil, fmt.Errorf("chunk size must be positive")
	}
	chunksDir := filepath.Join(dataDir, "chunks")
	tmpDir := filepath.Join(dataDir, "tmp")

	if err := durable.MkdirAll(chunksDir, 0755); err != nil {
		return nil, fmt.Errorf("create chunks dir: %w", err)
	}
	if err := durable.MkdirAll(tmpDir, 0755); err != nil {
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
		n, err := io.ReadFull(reader, buf)
		if n > 0 {
			data := make([]byte, n)
			copy(data, buf[:n])

			// Include the bytes so a new version cannot overwrite chunks still in use.
			hash := sha256.New()
			fmt.Fprintf(hash, "%s-%d\x00", fileName, index)
			hash.Write(data)
			chunkID := hex.EncodeToString(hash.Sum(nil))

			chunks = append(chunks, ChunkInfo{
				ChunkID: chunkID,
				Data:    data,
				Index:   index,
			})
			index++
		}
		if err == io.EOF || err == io.ErrUnexpectedEOF {
			break
		}
		if err != nil {
			return nil, fmt.Errorf("read file: %w", err)
		}
	}

	return chunks, nil
}

// StoreChunkTemp stages a chunk for replication.
func (cs *ChunkStore) StoreChunkTemp(txnID, chunkID string, data []byte) error {
	if !validTxnChunk(txnID, chunkID) {
		return fmt.Errorf("invalid transaction or chunk ID")
	}
	dir := filepath.Join(cs.DataDir, "tmp", txnID)
	if err := os.MkdirAll(dir, 0755); err != nil {
		return err
	}
	return durable.WriteFile(filepath.Join(dir, chunkID), data, 0644)
}

// CommitChunk publishes a complete, staged chunk and flushes the destination directory.
func (cs *ChunkStore) CommitChunk(txnID, chunkID string) error {
	if !validTxnChunk(txnID, chunkID) {
		return fmt.Errorf("invalid transaction or chunk ID")
	}
	dir := filepath.Join(cs.DataDir, "chunks")
	tmpDir := filepath.Join(cs.DataDir, "tmp", txnID)
	finalPath := filepath.Join(dir, chunkID)
	if err := os.Rename(filepath.Join(tmpDir, chunkID), finalPath); err != nil {
		// The same immutable chunk may already be present after a successful commit.
		if !errors.Is(err, os.ErrNotExist) || !cs.HasChunk(chunkID) {
			return err
		}
	}
	_ = os.Remove(tmpDir)
	return durable.SyncDir(dir)
}

// RollbackChunk deletes a temporary chunk (replication abort phase).
func (cs *ChunkStore) RollbackChunk(txnID, chunkID string) error {
	if !validTxnChunk(txnID, chunkID) {
		return fmt.Errorf("invalid transaction or chunk ID")
	}
	dir := filepath.Join(cs.DataDir, "tmp", txnID)
	err := os.Remove(filepath.Join(dir, chunkID))
	_ = os.Remove(dir)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	return err
}

func validTxnChunk(txnID, chunkID string) bool {
	return filepath.IsLocal(txnID) && filepath.Base(txnID) == txnID && txnID != "." && validChunkID(chunkID)
}

func validChunkID(id string) bool {
	if len(id) != 16 && len(id) != sha256.Size*2 {
		return false
	}
	_, err := hex.DecodeString(id)
	return err == nil
}

// GetChunk reads a chunk from permanent storage.
func (cs *ChunkStore) GetChunk(chunkID string) ([]byte, error) {
	if !validChunkID(chunkID) {
		return nil, fmt.Errorf("invalid chunk ID")
	}
	path := filepath.Join(cs.DataDir, "chunks", chunkID)
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("read chunk %s: %w", chunkID, err)
	}
	return data, nil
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
	return durable.WriteFile(path, data, 0644)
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
		if entry.IsDir() || !validChunkID(entry.Name()) {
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
