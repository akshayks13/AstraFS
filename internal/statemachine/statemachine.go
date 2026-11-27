package statemachine

import (
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"sync"
)

// CommandType identifies the type of state machine command.
type CommandType string

const (
	CmdPutFile    CommandType = "PUT_FILE"
	CmdDeleteFile CommandType = "DELETE_FILE"
	CmdLockFile   CommandType = "LOCK_FILE"
	CmdUnlockFile CommandType = "UNLOCK_FILE"
	CmdTxnUpdate  CommandType = "TXN_UPDATE"
)

var (
	ErrFileMissing    = errors.New("file not found")
	ErrFileLocked     = errors.New("file is locked")
	ErrNoLock         = errors.New("file is not locked")
	ErrNotLockOwner   = errors.New("unlock must come from the node that holds this lock")
	ErrLockChanged    = errors.New("file lock changed; check its current owner before retrying")
	ErrInvalidCommand = errors.New("invalid metadata command")
)

// Command is the structure replicated through the Raft log.
type Command struct {
	Type    CommandType     `json:"type"`
	Payload json.RawMessage `json:"payload"`
}

// FileMeta describes a stored file's chunk layout.
type FileMeta struct {
	FileName  string              `json:"fileName"`
	ChunkIDs  []string            `json:"chunkIds"`
	ChunkLocs map[string][]string `json:"chunkLocs"` // chunkID -> list of peer addresses holding it
	Size      int64               `json:"size"`
	CreatedAt int64               `json:"createdAt"` // unix timestamp
	UpdatedAt int64               `json:"updatedAt"` // unix timestamp
}

// LockInfo represents a file lock.
type LockInfo struct {
	Owner     int    `json:"owner"` // node ID
	Timestamp int64  `json:"timestamp"`
	RequestID string `json:"-"`
}

// TxnStatus is the status of a transaction.
type TxnStatus string

const (
	TxnPreparing TxnStatus = "PREPARING"
	TxnCommitted TxnStatus = "COMMITTED"
	TxnAborted   TxnStatus = "ABORTED"
)

// TxnRecord tracks a replication transaction.
type TxnRecord struct {
	TxnID        string    `json:"txnId"`
	Status       TxnStatus `json:"status"`
	Participants []string  `json:"participants"`
	FileName     string    `json:"fileName"`
}

// PutFilePayload is the payload for a PUT_FILE command.
type PutFilePayload struct {
	FileMeta        FileMeta `json:"fileMeta"`
	RequireExisting bool     `json:"requireExisting,omitempty"`
}

// DeleteFilePayload is the payload for a DELETE_FILE command.
type DeleteFilePayload struct {
	FileName string `json:"fileName"`
}

// LockFilePayload is the payload for LOCK/UNLOCK commands.
type LockFilePayload struct {
	FileName  string `json:"fileName"`
	NodeID    int    `json:"nodeId"`
	Timestamp int64  `json:"timestamp"`
	RequestID string `json:"requestId,omitempty"`
}

// TxnUpdatePayload is the payload for TXN_UPDATE commands.
type TxnUpdatePayload struct {
	TxnRecord TxnRecord `json:"txnRecord"`
}

// StateMachine is the replicated state machine holding all cluster metadata.
type StateMachine struct {
	mu sync.RWMutex

	OnLockChange func(fileName string, owner int, requestID string)

	// File metadata: fileName -> FileMeta
	Files map[string]*FileMeta

	// Lock table: fileName -> LockInfo
	Locks map[string]*LockInfo

	// Transaction registry: txnID -> TxnRecord
	Transactions map[string]*TxnRecord
}

// NewStateMachine creates a new empty state machine.
func NewStateMachine() *StateMachine {
	return &StateMachine{
		Files:        make(map[string]*FileMeta),
		Locks:        make(map[string]*LockInfo),
		Transactions: make(map[string]*TxnRecord),
	}
}

// Apply processes a committed command.
func (sm *StateMachine) Apply(cmdData json.RawMessage) error {
	var cmd Command
	if err := json.Unmarshal(cmdData, &cmd); err != nil {
		return fmt.Errorf("%w: %v", ErrInvalidCommand, err)
	}

	sm.mu.Lock()
	defer sm.mu.Unlock()

	switch cmd.Type {
	case CmdPutFile:
		var p PutFilePayload
		if err := json.Unmarshal(cmd.Payload, &p); err != nil {
			return fmt.Errorf("%w: %v", ErrInvalidCommand, err)
		}
		name := p.FileMeta.FileName
		if sm.Locks[name] != nil {
			return ErrFileLocked
		}
		if previous := sm.Files[name]; previous != nil {
			p.FileMeta.CreatedAt = previous.CreatedAt
		} else if p.RequireExisting {
			return ErrFileMissing
		}
		sm.Files[name] = &p.FileMeta
		log.Printf("[StateMachine] Stored file metadata: %s (%d chunks)", name, len(p.FileMeta.ChunkIDs))

	case CmdDeleteFile:
		var p DeleteFilePayload
		if err := json.Unmarshal(cmd.Payload, &p); err != nil {
			return fmt.Errorf("%w: %v", ErrInvalidCommand, err)
		}
		if sm.Locks[p.FileName] != nil {
			return ErrFileLocked
		}
		if sm.Files[p.FileName] == nil {
			return ErrFileMissing
		}
		delete(sm.Files, p.FileName)
		log.Printf("[StateMachine] Deleted file metadata: %s", p.FileName)

	case CmdLockFile:
		var p LockFilePayload
		if err := json.Unmarshal(cmd.Payload, &p); err != nil {
			return fmt.Errorf("%w: %v", ErrInvalidCommand, err)
		}
		if sm.Files[p.FileName] == nil {
			return ErrFileMissing
		}
		if sm.Locks[p.FileName] != nil {
			return ErrFileLocked
		}
		sm.Locks[p.FileName] = &LockInfo{Owner: p.NodeID, Timestamp: p.Timestamp, RequestID: p.RequestID}
		if sm.OnLockChange != nil {
			sm.OnLockChange(p.FileName, p.NodeID, p.RequestID)
		}
		log.Printf("[StateMachine] Locked file %s by node %d", p.FileName, p.NodeID)

	case CmdUnlockFile:
		var p LockFilePayload
		if err := json.Unmarshal(cmd.Payload, &p); err != nil {
			return fmt.Errorf("%w: %v", ErrInvalidCommand, err)
		}
		info := sm.Locks[p.FileName]
		if info == nil {
			return ErrNoLock
		}
		if info.Owner != p.NodeID {
			return ErrNotLockOwner
		}
		if info.RequestID != p.RequestID {
			return ErrLockChanged
		}
		delete(sm.Locks, p.FileName)
		if sm.OnLockChange != nil {
			sm.OnLockChange(p.FileName, 0, "")
		}
		log.Printf("[StateMachine] Unlocked file %s by node %d", p.FileName, p.NodeID)

	case CmdTxnUpdate:
		var p TxnUpdatePayload
		if err := json.Unmarshal(cmd.Payload, &p); err != nil {
			return fmt.Errorf("%w: %v", ErrInvalidCommand, err)
		}
		sm.Transactions[p.TxnRecord.TxnID] = &p.TxnRecord
		log.Printf("[StateMachine] Transaction %s -> %s", p.TxnRecord.TxnID, p.TxnRecord.Status)

	default:
		return fmt.Errorf("%w: %s", ErrInvalidCommand, cmd.Type)
	}
	return nil
}

// GetFile returns metadata for a file, or nil if not found.
func (sm *StateMachine) GetFile(name string) *FileMeta {
	sm.mu.RLock()
	defer sm.mu.RUnlock()
	return sm.Files[name]
}

// ListFiles returns all file names.
func (sm *StateMachine) ListFiles() []string {
	sm.mu.RLock()
	defer sm.mu.RUnlock()
	names := make([]string, 0, len(sm.Files))
	for name := range sm.Files {
		names = append(names, name)
	}
	return names
}

// GetAllFiles returns all file metadata.
func (sm *StateMachine) GetAllFiles() map[string]*FileMeta {
	sm.mu.RLock()
	defer sm.mu.RUnlock()
	result := make(map[string]*FileMeta, len(sm.Files))
	for k, v := range sm.Files {
		result[k] = v
	}
	return result
}

// GetLock returns lock info for a file, or nil if unlocked.
func (sm *StateMachine) GetLock(fileName string) *LockInfo {
	sm.mu.RLock()
	defer sm.mu.RUnlock()
	return sm.Locks[fileName]
}

// GetAllLocks returns all lock entries.
func (sm *StateMachine) GetAllLocks() map[string]*LockInfo {
	sm.mu.RLock()
	defer sm.mu.RUnlock()
	result := make(map[string]*LockInfo, len(sm.Locks))
	for k, v := range sm.Locks {
		result[k] = v
	}
	return result
}

// IsLocked checks if a file is locked.
func (sm *StateMachine) IsLocked(fileName string) bool {
	sm.mu.RLock()
	defer sm.mu.RUnlock()
	_, ok := sm.Locks[fileName]
	return ok
}

// IsLockedBy checks if a file is locked by a specific node.
func (sm *StateMachine) IsLockedBy(fileName string, nodeID int) bool {
	sm.mu.RLock()
	defer sm.mu.RUnlock()
	lock, ok := sm.Locks[fileName]
	return ok && lock.Owner == nodeID
}

// GetTransaction returns a transaction record.
func (sm *StateMachine) GetTransaction(txnID string) *TxnRecord {
	sm.mu.RLock()
	defer sm.mu.RUnlock()
	return sm.Transactions[txnID]
}

// BuildCommand is a helper to create a Command JSON.
func BuildCommand(cmdType CommandType, payload interface{}) (json.RawMessage, error) {
	payloadBytes, err := json.Marshal(payload)
	if err != nil {
		return nil, fmt.Errorf("marshal payload: %w", err)
	}
	cmd := Command{
		Type:    cmdType,
		Payload: payloadBytes,
	}
	return json.Marshal(cmd)
}
