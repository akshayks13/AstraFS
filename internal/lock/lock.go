package lock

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

// Shared HTTP client for lock RPCs.
var lockClient = &http.Client{
	Timeout: 2 * time.Second,
	Transport: &http.Transport{
		MaxIdleConns:        10,
		MaxIdleConnsPerHost: 3,
		IdleConnTimeout:     30 * time.Second,
		DialContext: (&net.Dialer{
			Timeout: 1 * time.Second,
		}).DialContext,
	},
}

// LockRequest represents a Ricart-Agrawala lock request message.
type LockRequest struct {
	NodeID    int    `json:"nodeId"`
	FileName  string `json:"fileName"`
	Timestamp int64  `json:"timestamp"` // Lamport clock value
}

// LockReply is the response to a lock request.
type LockReply struct {
	NodeID  int  `json:"nodeId"`
	Granted bool `json:"granted"`
}

// Coordinator implements the Ricart–Agrawala distributed mutual exclusion algorithm.
type Coordinator struct {
	mu sync.Mutex

	NodeID int
	Peers  []string // peer addresses

	// Lamport logical clock
	LamportClock int64

	// Per-file state
	requesting  map[string]bool          // are we requesting this file?
	inCS        map[string]bool          // are we in the critical section for this file?
	myTimestamp map[string]int64         // our request timestamp per file
	deferred    map[string][]LockRequest // deferred replies per file
	repliesRecv map[string]int           // count of replies received per file
	replyCh     map[string]chan struct{} // signal when enough replies received
	aborted     map[string]bool          // was this file's lock request aborted?

	// Callback to get current Raft leader address for Deadlock WFG updates
	GetLeader func() string
}

// NewCoordinator creates a new lock coordinator.
func NewCoordinator(nodeID int, peers []string) *Coordinator {
	return &Coordinator{
		NodeID:       nodeID,
		Peers:        peers,
		LamportClock: 0,
		requesting:   make(map[string]bool),
		inCS:         make(map[string]bool),
		myTimestamp:  make(map[string]int64),
		deferred:     make(map[string][]LockRequest),
		repliesRecv:  make(map[string]int),
		replyCh:      make(map[string]chan struct{}),
		aborted:      make(map[string]bool),
	}
}

// RequestLock acquires the distributed lock for a file using Ricart-Agrawala.
// Blocks until the lock is acquired or timeout.
func (c *Coordinator) RequestLock(fileName string) error {
	c.mu.Lock()
	c.LamportClock++
	ts := c.LamportClock
	c.requesting[fileName] = true
	c.aborted[fileName] = false
	c.myTimestamp[fileName] = ts
	c.repliesRecv[fileName] = 0
	ch := make(chan struct{}, 1)
	c.replyCh[fileName] = ch
	c.mu.Unlock()

	log.Printf("[Lock %d] Requesting lock for %s (ts=%d)", c.NodeID, fileName, ts)

	req := LockRequest{
		NodeID:    c.NodeID,
		FileName:  fileName,
		Timestamp: ts,
	}

	// Broadcast REQUEST to all peers
	var wg sync.WaitGroup
	for _, peer := range c.Peers {
		wg.Add(1)
		go func(peer string) {
			defer wg.Done()
			c.sendLockRequest(peer, req)
		}(peer)
	}

	// Wait for all requests to be sent (or timeout)
	done := make(chan struct{})
	go func() {
		wg.Wait()
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(3 * time.Second):
	}

	// Wait for replies from all peers
	needed := len(c.Peers)
	if needed == 0 {
		// No peers, we can directly enter CS
		c.mu.Lock()
		c.inCS[fileName] = true
		c.requesting[fileName] = false
		c.mu.Unlock()
		return nil
	}

	select {
	case <-ch:
		c.mu.Lock()
		// Check if we were aborted by the deadlock detector
		if c.aborted[fileName] {
			c.requesting[fileName] = false
			delete(c.aborted, fileName)
			c.mu.Unlock()
			return fmt.Errorf("lock request for %s aborted by deadlock detector", fileName)
		}
		c.inCS[fileName] = true
		c.requesting[fileName] = false
		c.mu.Unlock()
		log.Printf("[Lock %d] Acquired lock for %s", c.NodeID, fileName)
		return nil
	case <-time.After(10 * time.Second):
		c.mu.Lock()
		c.requesting[fileName] = false
		delete(c.replyCh, fileName)
		delete(c.aborted, fileName)
		c.mu.Unlock()
		return fmt.Errorf("lock acquisition timeout for %s", fileName)
	}
}

// ReleaseLock releases the distributed lock and sends deferred replies.
func (c *Coordinator) ReleaseLock(fileName string) {
	c.mu.Lock()
	c.inCS[fileName] = false
	deferred := c.deferred[fileName]
	c.deferred[fileName] = nil
	c.mu.Unlock()

	log.Printf("[Lock %d] Released lock for %s, sending %d deferred replies", c.NodeID, fileName, len(deferred))

	// Send deferred replies
	for _, req := range deferred {
		go c.sendReplyTo(req)
	}
}

// HandleLockRequest processes an incoming lock request from another node.
func (c *Coordinator) HandleLockRequest(req LockRequest) LockReply {
	c.mu.Lock()
	defer c.mu.Unlock()

	// Update Lamport clock
	if req.Timestamp > c.LamportClock {
		c.LamportClock = req.Timestamp
	}
	c.LamportClock++

	fileName := req.FileName

	// If we're in CS or we're requesting with higher priority, defer the reply
	if c.inCS[fileName] ||
		(c.requesting[fileName] && c.hasHigherPriority(fileName, req)) {
		c.deferred[fileName] = append(c.deferred[fileName], req)
		log.Printf("[Lock %d] Deferred reply to node %d for %s", c.NodeID, req.NodeID, fileName)
		return LockReply{NodeID: c.NodeID, Granted: false}
	}

	// Otherwise, immediately grant
	return LockReply{NodeID: c.NodeID, Granted: true}
}

// HandleLockReply processes an incoming lock reply.
func (c *Coordinator) HandleLockReply(reply LockReply, fileName string) {
	c.mu.Lock()

	if !c.requesting[fileName] {
		c.mu.Unlock()
		return
	}

	c.repliesRecv[fileName]++
	count := c.repliesRecv[fileName]
	needed := len(c.Peers)

	// Track edge removal info before unlocking
	shouldRemoveEdge := reply.Granted && reply.NodeID != 0
	edgeHolder := reply.NodeID

	if count >= needed {
		log.Printf("[Lock %d] All replies received for %s — entering critical section", c.NodeID, fileName)
		if ch, ok := c.replyCh[fileName]; ok {
			select {
			case ch <- struct{}{}:
			default:
			}
		}
	}
	c.mu.Unlock()

	// Send edge update outside the lock to avoid mutex deadlock during HTTP call
	if shouldRemoveEdge {
		c.sendEdgeUpdate(c.NodeID, edgeHolder, false)
	}
}

// hasHigherPriority returns true if we (this node) have higher priority than the requester.
// Lower timestamp = higher priority. Break ties with lower node ID.
func (c *Coordinator) hasHigherPriority(fileName string, req LockRequest) bool {
	myTs := c.myTimestamp[fileName]
	if myTs < req.Timestamp {
		return true
	}
	if myTs == req.Timestamp && c.NodeID < req.NodeID {
		return true
	}
	return false
}

// IsHolding returns true if this node holds the lock for the given file.
func (c *Coordinator) IsHolding(fileName string) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.inCS[fileName]
}

// ---- HTTP RPC helpers ----

func (c *Coordinator) sendLockRequest(peer string, req LockRequest) {
	data, err := json.Marshal(req)
	if err != nil {
		return
	}
	url := fmt.Sprintf("http://%s/internal/lock/request", peer)
	resp, err := lockClient.Post(url, "application/json", bytes.NewReader(data))
	if err != nil {
		log.Printf("[Lock %d] Failed to send lock request to %s: %v", c.NodeID, peer, err)
		// If peer is unreachable, count it as a reply to avoid blocking
		c.HandleLockReply(LockReply{Granted: true}, req.FileName)
		return
	}
	defer resp.Body.Close()

	var reply LockReply
	if err := json.NewDecoder(resp.Body).Decode(&reply); err != nil {
		log.Printf("[Lock %d] Failed to decode lock reply from %s: %v", c.NodeID, peer, err)
		// Count as granted if we can't decode
		c.HandleLockReply(LockReply{Granted: true}, req.FileName)
		return
	}

	if reply.Granted {
		c.HandleLockReply(reply, req.FileName)
	} else {
		log.Printf("[Lock %d] Peer %s deferred us for %s — waiting for release", c.NodeID, peer, req.FileName)
		c.sendEdgeUpdate(c.NodeID, reply.NodeID, true) // Add edge: We are waiting for them
	}
}

func (c *Coordinator) sendEdgeUpdate(waiter, holder int, isAdd bool) {
	if c.GetLeader == nil {
		return
	}
	leader := c.GetLeader()
	if leader == "" {
		return
	}
	endpoint := "remove"
	if isAdd {
		endpoint = "edge"
	}
	url := fmt.Sprintf("http://%s/internal/deadlock/%s", leader, endpoint)
	data, _ := json.Marshal(map[string]int{"waiter": waiter, "holder": holder})
	resp, err := lockClient.Post(url, "application/json", bytes.NewReader(data))
	if err == nil {
		resp.Body.Close()
	}
}

func (c *Coordinator) sendReplyTo(req LockRequest) {
	// Find peer address for the requesting node — we'll look it up by broadcasting
	// In practice, we need a mapping from nodeID to address
	// For now, we send to all peers and they filter by nodeID
	reply := LockReply{NodeID: c.NodeID, Granted: true}
	data, err := json.Marshal(map[string]interface{}{
		"reply":        reply,
		"fileName":     req.FileName,
		"targetNodeId": req.NodeID,
	})
	if err != nil {
		return
	}

	for _, peer := range c.Peers {
		url := fmt.Sprintf("http://%s/internal/lock/reply", peer)
		resp, err := lockClient.Post(url, "application/json", bytes.NewReader(data))
		if err != nil {
			continue
		}
		resp.Body.Close()
	}
}

// HandleAbort forcefully aborts all pending lock requests due to deadlock detection.
func (c *Coordinator) HandleAbort() {
	c.mu.Lock()
	defer c.mu.Unlock()

	for fileName, isRequesting := range c.requesting {
		if isRequesting {
			log.Printf("[Lock %d] ABORTED lock request for %s by Deadlock Detector!", c.NodeID, fileName)
			c.aborted[fileName] = true
			c.requesting[fileName] = false
			if ch, ok := c.replyCh[fileName]; ok {
				// Safely signal (don't close — avoids panic if multiple aborts fire)
				select {
				case ch <- struct{}{}:
				default:
				}
				delete(c.replyCh, fileName)
			}
		}
	}
}
