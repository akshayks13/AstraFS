package lock

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"fmt"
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

// LockRequest represents a Ricart–Agrawala lock request message.
type LockRequest struct {
	NodeID    int    `json:"nodeId"`
	FileName  string `json:"fileName"`
	Timestamp int64  `json:"timestamp"`
	RequestID string `json:"requestId"`
}

// LockReply is the response to a lock request.
type LockReply struct {
	NodeID    int    `json:"nodeId"`
	Granted   bool   `json:"granted"`
	RequestID string `json:"requestId"`
}

var (
	ErrAlreadyRequested = errors.New("this node already holds or is requesting the lock")
	ErrUnavailable      = errors.New("every peer must grant permission to acquire the lock")
	ErrDeadlock         = errors.New("lock request aborted by deadlock detector")
)

type pendingLock struct {
	request LockRequest
	grants  map[int]bool
	waiting map[int]bool
	done    chan struct{}
	ready   bool
	err     error
}

func (p *pendingLock) finish(err error) {
	if !p.ready {
		p.err, p.ready = err, true
		close(p.done)
	}
}

// Coordinator orders explicit file lock requests with Lamport timestamps.
type Coordinator struct {
	mu           sync.Mutex
	nodeID       int
	peers        []string
	clock        int64
	pending      map[string]*pendingLock
	reservations map[string]string
	committed    map[string]bool
	deferred     map[string]map[int]LockRequest

	// GetLeader returns the Raft leader to which wait-for graph updates should be sent.
	GetLeader func() string
}

func NewCoordinator(nodeID int, peers []string) *Coordinator {
	return &Coordinator{
		nodeID: nodeID, peers: peers, clock: time.Now().UnixNano(),
		pending: make(map[string]*pendingLock), reservations: make(map[string]string),
		committed: make(map[string]bool), deferred: make(map[string]map[int]LockRequest),
	}
}

// RequestLock reserves the lock after every configured peer grants permission.
// The reservation is held until Raft applies the lock or the caller cancels it.
func (c *Coordinator) RequestLock(ctx context.Context, fileName string) (string, error) {
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()

	c.mu.Lock()
	if c.pending[fileName] != nil || c.reservations[fileName] != "" || c.committed[fileName] {
		c.mu.Unlock()
		return "", ErrAlreadyRequested
	}
	c.clock++
	pending := &pendingLock{
		request: LockRequest{NodeID: c.nodeID, FileName: fileName, Timestamp: c.clock, RequestID: rand.Text()},
		grants:  make(map[int]bool), waiting: make(map[int]bool), done: make(chan struct{}),
	}
	c.pending[fileName] = pending
	if len(c.peers) == 0 {
		pending.finish(nil)
	}
	c.mu.Unlock()

	for _, peer := range c.peers {
		go c.sendLockRequest(ctx, peer, pending.request)
	}
	select {
	case <-pending.done:
	case <-ctx.Done():
	}

	c.mu.Lock()
	delete(c.pending, fileName)
	err := pending.err
	if ctx.Err() != nil {
		err = fmt.Errorf("%w: %v", ErrUnavailable, ctx.Err())
	}
	if err == nil {
		c.reservations[fileName] = pending.request.RequestID
	}
	c.replyIfAvailable(fileName)
	c.mu.Unlock()

	for holder := range pending.waiting {
		go c.sendEdgeUpdate(pending.request, holder, false)
	}
	if err != nil {
		return "", err
	}
	return pending.request.RequestID, nil
}

// CancelReservation releases a failed proposal's local reservation.
func (c *Coordinator) CancelReservation(fileName, requestID string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.reservations[fileName] == requestID {
		delete(c.reservations, fileName)
		c.replyIfAvailable(fileName)
	}
}

// ObserveLock tracks committed lock state, including locks replayed at startup.
func (c *Coordinator) ObserveLock(fileName string, owner int, requestID string) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if owner == c.nodeID {
		c.committed[fileName] = true
		if c.reservations[fileName] == requestID {
			delete(c.reservations, fileName)
		}
	} else {
		delete(c.committed, fileName)
	}
	c.replyIfAvailable(fileName)
}

// Reservation returns a request ID when its committed metadata may still be catching up.
func (c *Coordinator) Reservation(fileName string) string {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.reservations[fileName]
}

// replyIfAvailable runs with c.mu held.
func (c *Coordinator) replyIfAvailable(fileName string) {
	if c.pending[fileName] != nil || c.reservations[fileName] != "" || c.committed[fileName] {
		return
	}
	for _, request := range c.deferred[fileName] {
		go c.sendReplyTo(request)
	}
	delete(c.deferred, fileName)
}

func (c *Coordinator) HandleLockRequest(req LockRequest) LockReply {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.clock = max(c.clock, req.Timestamp) + 1
	fileName := req.FileName
	pending := c.pending[fileName]
	higherPriority := pending != nil && (pending.request.Timestamp < req.Timestamp ||
		(pending.request.Timestamp == req.Timestamp && c.nodeID < req.NodeID))
	held := c.reservations[fileName] != "" || c.committed[fileName]
	if held || higherPriority {
		if c.deferred[fileName] == nil {
			c.deferred[fileName] = make(map[int]LockRequest)
		}
		if earlier := c.deferred[fileName][req.NodeID]; earlier.Timestamp <= req.Timestamp {
			c.deferred[fileName][req.NodeID] = req
		}
	}
	return LockReply{NodeID: c.nodeID, RequestID: req.RequestID, Granted: !held && !higherPriority}
}

func (c *Coordinator) HandleLockReply(reply LockReply, fileName string) {
	c.mu.Lock()
	pending := c.pending[fileName]
	if pending == nil || pending.request.RequestID != reply.RequestID ||
		!reply.Granted || reply.NodeID <= 0 || reply.NodeID == c.nodeID {
		c.mu.Unlock()
		return
	}
	pending.grants[reply.NodeID] = true
	wasWaiting := pending.waiting[reply.NodeID]
	delete(pending.waiting, reply.NodeID)
	if len(pending.grants) == len(c.peers) {
		pending.finish(nil)
	}
	c.mu.Unlock()

	if wasWaiting {
		go c.sendEdgeUpdate(pending.request, reply.NodeID, false)
	}
}

func (c *Coordinator) sendLockRequest(ctx context.Context, peer string, req LockRequest) {
	var reply LockReply
	err := post(ctx, peer, "lock/request", req, &reply)
	if err != nil || reply.NodeID <= 0 || reply.NodeID == c.nodeID || reply.RequestID != req.RequestID {
		c.mu.Lock()
		defer c.mu.Unlock()
		if pending := c.pending[req.FileName]; pending != nil && pending.request.RequestID == req.RequestID {
			pending.finish(fmt.Errorf("%w: no valid reply from %s", ErrUnavailable, peer))
		}
		return
	}
	if reply.Granted {
		c.HandleLockReply(reply, req.FileName)
		return
	}

	c.mu.Lock()
	pending := c.pending[req.FileName]
	if pending == nil || pending.request.RequestID != req.RequestID || pending.grants[reply.NodeID] {
		c.mu.Unlock()
		return
	}
	pending.waiting[reply.NodeID] = true
	c.mu.Unlock()

	c.sendEdgeUpdate(req, reply.NodeID, true)
	c.mu.Lock()
	resolved := c.pending[req.FileName] != pending || !pending.waiting[reply.NodeID]
	c.mu.Unlock()
	if resolved {
		c.sendEdgeUpdate(req, reply.NodeID, false)
	}
}

type EdgeUpdate struct {
	Waiter    int    `json:"waiter"`
	Holder    int    `json:"holder"`
	RequestID string `json:"requestId"`
}

func (c *Coordinator) sendEdgeUpdate(req LockRequest, holder int, add bool) {
	if c.GetLeader == nil {
		return
	}
	leader := c.GetLeader()
	if leader == "" {
		return
	}
	endpoint := "deadlock/remove"
	if add {
		endpoint = "deadlock/edge"
	}
	_ = post(context.Background(), leader, endpoint,
		EdgeUpdate{Waiter: req.NodeID, Holder: holder, RequestID: req.RequestID}, nil)
}

func (c *Coordinator) sendReplyTo(req LockRequest) {
	message := struct {
		Reply        LockReply `json:"reply"`
		FileName     string    `json:"fileName"`
		TargetNodeID int       `json:"targetNodeId"`
	}{
		Reply:    LockReply{NodeID: c.nodeID, Granted: true, RequestID: req.RequestID},
		FileName: req.FileName, TargetNodeID: req.NodeID,
	}
	for _, peer := range c.peers {
		go post(context.Background(), peer, "lock/reply", message, nil)
	}
}

// HandleAbort cancels pending requests and leaves previously committed locks held.
func (c *Coordinator) HandleAbort() {
	c.mu.Lock()
	defer c.mu.Unlock()
	for _, pending := range c.pending {
		pending.finish(ErrDeadlock)
	}
}

func post(ctx context.Context, peer, action string, value, reply any) error {
	data, err := json.Marshal(value)
	if err != nil {
		return err
	}
	url := fmt.Sprintf("http://%s/internal/%s", peer, action)
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, url, bytes.NewReader(data))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := lockClient.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("HTTP %d", resp.StatusCode)
	}
	if reply != nil {
		return json.NewDecoder(resp.Body).Decode(reply)
	}
	return nil
}
