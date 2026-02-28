package transaction

import (
	"bytes"
	"encoding/json"
	"fmt"
	"log"
	"net"
	"net/http"
	"sync"
	"time"
)

// Shared HTTP client for 2PC RPCs.
var txnClient = &http.Client{
	Timeout: 3 * time.Second,
	Transport: &http.Transport{
		MaxIdleConns:        10,
		MaxIdleConnsPerHost: 3,
		IdleConnTimeout:     30 * time.Second,
		DialContext: (&net.Dialer{
			Timeout: 2 * time.Second,
		}).DialContext,
	},
}

// TxnPhase represents the current phase of a 2PC transaction.
type TxnPhase string

const (
	PhasePrepare TxnPhase = "PREPARE"
	PhaseCommit  TxnPhase = "COMMIT"
	PhaseAbort   TxnPhase = "ABORT"
)

// PrepareRequest is sent to participants in Phase 1.
type PrepareRequest struct {
	TxnID   string `json:"txnId"`
	ChunkID string `json:"chunkId"`
	Data    []byte `json:"data"` // base64-encoded in JSON
}

// PrepareReply is the participant's response to a prepare request.
type PrepareReply struct {
	TxnID    string `json:"txnId"`
	ChunkID  string `json:"chunkId"`
	Vote     bool   `json:"vote"` // true = YES, false = NO
	NodeAddr string `json:"nodeAddr"`
}

// CommitRequest is sent to participants in Phase 2.
type CommitRequest struct {
	TxnID   string `json:"txnId"`
	ChunkID string `json:"chunkId"`
	Commit  bool   `json:"commit"` // true = commit, false = abort
}

// Coordinator manages 2PC transactions.
type Coordinator struct {
	mu sync.Mutex

	// Metrics
	TxnsCommitted int
	TxnsAborted   int
}

// NewCoordinator creates a new 2PC coordinator.
func NewCoordinator() *Coordinator {
	return &Coordinator{}
}

// ReplicateChunk runs 2PC to replicate a chunk to the given set of nodes.
// Returns nil if all replicas committed, otherwise error.
func (tc *Coordinator) ReplicateChunk(txnID, chunkID string, data []byte, replicas []string) error {
	log.Printf("[2PC] Starting transaction %s for chunk %s -> replicas: %v", txnID, chunkID, replicas)

	// Phase 1: Prepare
	votes := make([]PrepareReply, 0, len(replicas))
	var voteMu sync.Mutex
	var wg sync.WaitGroup

	for _, replica := range replicas {
		wg.Add(1)
		go func(replica string) {
			defer wg.Done()
			reply, err := sendPrepare(replica, PrepareRequest{
				TxnID:   txnID,
				ChunkID: chunkID,
				Data:    data,
			})
			voteMu.Lock()
			defer voteMu.Unlock()
			if err != nil {
				log.Printf("[2PC] Prepare failed for %s: %v", replica, err)
				votes = append(votes, PrepareReply{TxnID: txnID, ChunkID: chunkID, Vote: false, NodeAddr: replica})
			} else {
				votes = append(votes, reply)
			}
		}(replica)
	}

	// Wait with timeout
	done := make(chan struct{})
	go func() {
		wg.Wait()
		close(done)
	}()

	select {
	case <-done:
	case <-time.After(5 * time.Second):
		log.Printf("[2PC] Prepare phase timed out for txn %s", txnID)
	}

	// Check votes
	allYes := true
	voteMu.Lock()
	for _, v := range votes {
		if !v.Vote {
			allYes = false
			break
		}
	}
	if len(votes) < len(replicas) {
		allYes = false
	}
	voteMu.Unlock()

	// Phase 2: Commit or Abort
	if allYes {
		log.Printf("[2PC] All votes YES for txn %s — committing", txnID)
		tc.sendCommitToAll(txnID, chunkID, replicas, true)
		tc.mu.Lock()
		tc.TxnsCommitted++
		tc.mu.Unlock()
		return nil
	}

	log.Printf("[2PC] Some votes NO for txn %s — aborting", txnID)
	tc.sendCommitToAll(txnID, chunkID, replicas, false)
	tc.mu.Lock()
	tc.TxnsAborted++
	tc.mu.Unlock()
	return fmt.Errorf("2PC aborted: not all participants voted YES")
}

func (tc *Coordinator) sendCommitToAll(txnID, chunkID string, replicas []string, commit bool) {
	var wg sync.WaitGroup
	for _, replica := range replicas {
		wg.Add(1)
		go func(replica string) {
			defer wg.Done()
			sendCommit(replica, CommitRequest{
				TxnID:   txnID,
				ChunkID: chunkID,
				Commit:  commit,
			})
		}(replica)
	}

	done := make(chan struct{})
	go func() {
		wg.Wait()
		close(done)
	}()

	select {
	case <-done:
	case <-time.After(5 * time.Second):
	}
}

// ---- HTTP helpers ----

func sendPrepare(peer string, req PrepareRequest) (PrepareReply, error) {
	data, err := json.Marshal(req)
	if err != nil {
		return PrepareReply{}, err
	}
	url := fmt.Sprintf("http://%s/transaction/prepare", peer)
	resp, err := txnClient.Post(url, "application/json", bytes.NewReader(data))
	if err != nil {
		return PrepareReply{}, err
	}
	defer resp.Body.Close()

	var reply PrepareReply
	if err := json.NewDecoder(resp.Body).Decode(&reply); err != nil {
		return PrepareReply{}, err
	}
	return reply, nil
}

func sendCommit(peer string, req CommitRequest) {
	data, err := json.Marshal(req)
	if err != nil {
		return
	}
	url := fmt.Sprintf("http://%s/transaction/commit", peer)
	resp, err := txnClient.Post(url, "application/json", bytes.NewReader(data))
	if err != nil {
		log.Printf("[2PC] Failed to send commit/abort to %s: %v", peer, err)
		return
	}
	resp.Body.Close()
}
