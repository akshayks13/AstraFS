package raft

import (
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"os"

	"astrafs/internal/durable"
)

type diskState struct {
	Term        int        `json:"term"`
	VotedFor    int        `json:"votedFor"`
	CommitIndex int        `json:"commitIndex"`
	Entries     []LogEntry `json:"entries"`
}

func (rn *RaftNode) load() error {
	data, err := os.ReadFile(rn.statePath)
	if errors.Is(err, os.ErrNotExist) {
		return nil
	}
	if err != nil {
		return err
	}
	var state diskState
	if err := json.Unmarshal(data, &state); err != nil {
		return err
	}
	if state.Term < 0 || state.CommitIndex < 0 || state.CommitIndex > len(state.Entries) {
		return errors.New("invalid term or commit index")
	}
	for i, entry := range state.Entries {
		if entry.Index != i+1 || entry.Term < 1 || entry.Term > state.Term ||
			(i > 0 && entry.Term < state.Entries[i-1].Term) || !json.Valid(entry.Command) {
			return fmt.Errorf("invalid log entry at index %d", i+1)
		}
	}
	rn.CurrentTerm = state.Term
	rn.VotedFor = state.VotedFor
	rn.Log.Entries = state.Entries
	rn.CommitIndex = state.CommitIndex
	rn.applyCommitted()
	return nil
}

// persist runs with rn.mu held. A node with a failed disk write stops participating
// until it restarts, since it cannot safely acknowledge votes or log entries.
func (rn *RaftNode) persist() bool {
	state := diskState{rn.CurrentTerm, rn.VotedFor, rn.CommitIndex, rn.Log.Entries}
	data, err := json.Marshal(state)
	if err == nil {
		err = durable.WriteFile(rn.statePath, data, 0600)
	}
	if err != nil {
		log.Printf("[Raft %d] Failed to persist state: %v", rn.ID, err)
		rn.storageFailed = true
		rn.loseLeadership()
		return false
	}
	return true
}
