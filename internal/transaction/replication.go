package transaction

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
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
	FailedNodes  []string // nodes without a confirmed commit
	Error        error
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

// Give other healthy peers a short chance to finish after quorum is confirmed.
const replicaGrace = 200 * time.Millisecond

type replicaEvent struct {
	index     int
	prepared  bool
	committed bool
}

// ReplicateChunk starts the commit phase once enough peers prepare. The caller
// has already stored a durable local copy and can count it toward the quorum.
func (tc *Coordinator) ReplicateChunk(ctx context.Context, txnID, chunkID string, data []byte, replicas []string) ReplicationResult {
	workCtx, cancel := context.WithCancel(ctx)
	defer cancel()

	quorum := (len(replicas)+1)/2 + 1
	events := make(chan replicaEvent, 2*len(replicas))
	commit := make(chan struct{})
	request := PrepareRequest{TxnID: txnID, ChunkID: chunkID, Data: data}
	for i, peer := range replicas {
		go replicateToPeer(workCtx, peer, i, request, commit, events)
	}

	prepared, copies, pending := 1, 1, len(replicas)
	confirmed := make([]bool, len(replicas))
	var grace <-chan time.Time
collect:
	for pending > 0 && copies+pending >= quorum {
		select {
		case event := <-events:
			if event.prepared {
				prepared++
				if prepared == quorum {
					close(commit)
				}
				continue
			}
			pending--
			if event.committed {
				confirmed[event.index] = true
				copies++
				if copies == quorum && pending > 0 {
					timer := time.NewTimer(replicaGrace)
					defer timer.Stop()
					grace = timer.C
				}
			}
		case <-grace:
			break collect
		case <-ctx.Done():
			break collect
		}
	}

	var result ReplicationResult
	for i, peer := range replicas {
		if confirmed[i] {
			result.SuccessNodes = append(result.SuccessNodes, peer)
		} else {
			result.FailedNodes = append(result.FailedNodes, peer)
		}
	}

	result.Error = ctx.Err()
	if result.Error == nil && copies < quorum {
		result.Error = fmt.Errorf("%w: %d of %d copies confirmed, need %d", ErrNoQuorum, copies, len(replicas)+1, quorum)
	}
	tc.mu.Lock()
	defer tc.mu.Unlock()
	if result.Error != nil {
		tc.ReplicationsFailed++
	} else {
		tc.ReplicationsSucceeded++
	}
	return result
}

func replicateToPeer(ctx context.Context, peer string, index int, request PrepareRequest, commit <-chan struct{}, events chan<- replicaEvent) {
	decision := CommitRequest{TxnID: request.TxnID, ChunkID: request.ChunkID}
	confirmed := false
	defer func() {
		events <- replicaEvent{index: index, committed: confirmed}
		if !confirmed {
			// Cleanup is best effort. The HTTP client bounds its runtime, and the
			// foreground write does not wait for an unreachable peer to abort.
			decision.Commit = false
			_ = sendDecision(context.WithoutCancel(ctx), peer, decision)
		}
	}()

	reply, err := sendPrepare(ctx, peer, request)
	if err != nil {
		if ctx.Err() == nil {
			log.Printf("[Replication] Prepare on %s: %v", peer, err)
		}
		return
	}
	if !reply.Vote || reply.TxnID != request.TxnID || reply.ChunkID != request.ChunkID {
		return
	}
	events <- replicaEvent{index: index, prepared: true}

	select {
	case <-commit:
		decision.Commit = true
		err := sendDecision(ctx, peer, decision)
		if err != nil && ctx.Err() == nil {
			log.Printf("[Replication] Commit on %s: %v", peer, err)
		}
		confirmed = err == nil
	case <-ctx.Done():
	}
}

var ErrNoQuorum = errors.New("chunk replication quorum unavailable")

func sendPrepare(ctx context.Context, peer string, req PrepareRequest) (PrepareReply, error) {
	resp, err := post(ctx, peer, "prepare", req)
	if err != nil {
		return PrepareReply{}, err
	}
	defer resp.Body.Close()
	var reply PrepareReply
	err = json.NewDecoder(resp.Body).Decode(&reply)
	return reply, err
}

func sendDecision(ctx context.Context, peer string, req CommitRequest) error {
	resp, err := post(ctx, peer, "commit", req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	var reply struct {
		Status string `json:"status"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&reply); err != nil {
		return err
	}
	if reply.Status != "ok" {
		return fmt.Errorf("chunk decision not acknowledged")
	}
	return nil
}

func post(ctx context.Context, peer, action string, value any) (*http.Response, error) {
	data, err := json.Marshal(value)
	if err != nil {
		return nil, err
	}
	url := fmt.Sprintf("http://%s/transaction/%s", peer, action)
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, url, bytes.NewReader(data))
	if err != nil {
		return nil, err
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := txnClient.Do(req)
	if err != nil {
		return nil, err
	}
	if resp.StatusCode != http.StatusOK {
		resp.Body.Close()
		return nil, fmt.Errorf("HTTP %d", resp.StatusCode)
	}
	return resp, nil
}
