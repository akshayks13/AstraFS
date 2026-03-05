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

// Shared HTTP client for replication RPCs.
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

// TxnPhase represents the current phase of a replication transaction.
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

// ReplicationResult contains the outcome of a quorum-based replication.
type ReplicationResult struct {
	SuccessNodes []string // nodes that voted YES and were committed
	FailedNodes  []string // nodes that failed or voted NO
	Error        error    // non-nil only if quorum was NOT reached
}

// Coordinator manages quorum-based replication transactions.
type Coordinator struct {
	mu sync.Mutex

	// Metrics
	ReplicationsSucceeded int
	ReplicationsFailed    int
}

// NewCoordinator creates a new replication coordinator.
func NewCoordinator() *Coordinator {
	return &Coordinator{}
}

// ReplicateChunk runs quorum-based replication to store a chunk on the given set of nodes.
// Returns a ReplicationResult indicating which nodes succeeded.
// The replication succeeds if a majority (quorum) of replicas confirm.
func (tc *Coordinator) ReplicateChunk(txnID, chunkID string, data []byte, replicas []string) ReplicationResult {
	log.Printf("[Replication] Starting transaction %s for chunk %s -> replicas: %v", txnID, chunkID, replicas)

	// Phase 1: Prepare — send chunk data to all replicas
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
				log.Printf("[Replication] Prepare failed for %s: %v", replica, err)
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
		log.Printf("[Replication] Prepare phase timed out for txn %s", txnID)
	}

	// Separate nodes into success and failure lists
	var successNodes []string
	var failedNodes []string

	voteMu.Lock()
	for _, v := range votes {
		if v.Vote {
			successNodes = append(successNodes, v.NodeAddr)
		} else {
			failedNodes = append(failedNodes, v.NodeAddr)
		}
	}
	// Any replicas that didn't respond at all count as failed
	respondedAddrs := make(map[string]bool)
	for _, v := range votes {
		respondedAddrs[v.NodeAddr] = true
	}
	for _, replica := range replicas {
		if !respondedAddrs[replica] {
			failedNodes = append(failedNodes, replica)
		}
	}
	voteMu.Unlock()

	// Quorum check: need majority of ALL replicas to succeed.
	// We assume the local node (the leader initiating this) ALWAYS has a copy,
	// so total replicas involved is len(replicas) + 1.
	totalReplicas := len(replicas) + 1
	quorum := totalReplicas/2 + 1

	// Since the local node is already successful, we need (quorum - 1) remote successes.
	requiredRemoteSuccesses := quorum - 1

	// Phase 2: Commit successful nodes, Abort failed nodes
	if len(successNodes) >= requiredRemoteSuccesses {
		log.Printf("[Replication] Quorum reached for txn %s (%d/%d nodes) — committing successful nodes",
			txnID, len(successNodes), len(replicas))

		// Commit only the nodes that voted YES
		tc.sendDecisionToNodes(txnID, chunkID, successNodes, true)
		// Abort the nodes that voted NO (clean up their temp files)
		if len(failedNodes) > 0 {
			tc.sendDecisionToNodes(txnID, chunkID, failedNodes, false)
			log.Printf("[Replication] Rolled back %d failed nodes for txn %s", len(failedNodes), txnID)
		}

		tc.mu.Lock()
		tc.ReplicationsSucceeded++
		tc.mu.Unlock()

		return ReplicationResult{
			SuccessNodes: successNodes,
			FailedNodes:  failedNodes,
			Error:        nil,
		}
	}

	// Quorum NOT reached — abort everything
	log.Printf("[Replication] Quorum NOT reached for txn %s (%d/%d remote nodes succeeded, needed %d) — aborting all",
		txnID, len(successNodes), len(replicas), requiredRemoteSuccesses)
	allNodes := append(successNodes, failedNodes...)
	tc.sendDecisionToNodes(txnID, chunkID, allNodes, false)

	tc.mu.Lock()
	tc.ReplicationsFailed++
	tc.mu.Unlock()

	return ReplicationResult{
		SuccessNodes: nil,
		FailedNodes:  replicas,
		Error:        fmt.Errorf("quorum not reached: only %d/%d remote replicas succeeded (need %d for total quorum of %d)", len(successNodes), len(replicas), requiredRemoteSuccesses, quorum),
	}
}

// sendDecisionToNodes sends commit or abort to a specific list of nodes.
func (tc *Coordinator) sendDecisionToNodes(txnID, chunkID string, nodes []string, commit bool) {
	var wg sync.WaitGroup
	for _, node := range nodes {
		wg.Add(1)
		go func(node string) {
			defer wg.Done()
			sendCommit(node, CommitRequest{
				TxnID:   txnID,
				ChunkID: chunkID,
				Commit:  commit,
			})
		}(node)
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
		log.Printf("[Replication] Failed to send commit/abort to %s: %v", peer, err)
		return
	}
	resp.Body.Close()
}
