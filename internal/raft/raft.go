package raft

import (
	"bytes"
	"encoding/json"
	"fmt"
	"log"
	"math/rand"
	"net"
	"net/http"
	"sync"
	"time"
)

// Shared HTTP client with connection pooling for all Raft RPCs.
var rpcClient = &http.Client{
	Timeout: 2 * time.Second,
	Transport: &http.Transport{
		MaxIdleConns:        20,
		MaxIdleConnsPerHost: 5,
		IdleConnTimeout:     30 * time.Second,
		DialContext: (&net.Dialer{
			Timeout: 1 * time.Second,
		}).DialContext,
	},
}

// Role represents the Raft role of a node.
type Role int

const (
	Follower Role = iota
	Candidate
	Leader
)

func (r Role) String() string {
	switch r {
	case Follower:
		return "follower"
	case Candidate:
		return "candidate"
	case Leader:
		return "leader"
	default:
		return "unknown"
	}
}

// ApplyFunc is called when a committed log entry should be applied to the state machine.
type ApplyFunc func(entry LogEntry)

// RaftNode is the core Raft consensus engine.
type RaftNode struct {
	mu sync.Mutex

	// Identity
	ID       int
	Peers    []string // "host:port" of peers
	SelfAddr string   // this node's advertised address

	// Persistent state
	CurrentTerm int
	VotedFor    int // -1 means none
	Log         *Log

	// Volatile state
	Role        Role
	CommitIndex int
	LastApplied int
	LeaderID    int    // ID of current known leader, -1 if unknown
	LeaderAddr  string // address of current leader (learned from AppendEntries)

	// Leader-only volatile state
	NextIndex  map[string]int // peer -> next log index to send
	MatchIndex map[string]int // peer -> highest replicated index

	// Channels & timers
	applyCh         chan LogEntry
	applyFunc       ApplyFunc
	lastContact     time.Time
	electionTimeout time.Duration
	heartbeatTimer  *time.Ticker
	stopCh          chan struct{}

	// Metrics
	ElectionsTriggered int
	EntriesCommitted   int
}

// NewRaftNode creates a new Raft node. selfAddr is this node's "host:port" for peers to reach it.
func NewRaftNode(id int, peers []string, selfAddr string, applyFunc ApplyFunc) *RaftNode {
	rn := &RaftNode{
		ID:          id,
		Peers:       peers,
		SelfAddr:    selfAddr,
		CurrentTerm: 0,
		VotedFor:    -1,
		Log:         NewLog(),
		Role:        Follower,
		CommitIndex: 0,
		LastApplied: 0,
		LeaderID:    -1,
		NextIndex:   make(map[string]int),
		MatchIndex:  make(map[string]int),
		applyCh:     make(chan LogEntry, 256),
		applyFunc:   applyFunc,
		stopCh:      make(chan struct{}),
	}
	return rn
}

// Start begins the Raft event loops.
func (rn *RaftNode) Start() {
	rn.mu.Lock()
	rn.electionTimeout = rn.randomElectionTimeout()
	rn.lastContact = time.Now()
	rn.mu.Unlock()

	go rn.electionLoop()
	go rn.applyLoop()
	log.Printf("[Raft %d] Started as Follower, term=%d", rn.ID, rn.CurrentTerm)
}

// Stop gracefully stops the Raft node.
func (rn *RaftNode) Stop() {
	close(rn.stopCh)
	if rn.heartbeatTimer != nil {
		rn.heartbeatTimer.Stop()
	}
}

// GetRole returns the current role.
func (rn *RaftNode) GetRole() Role {
	rn.mu.Lock()
	defer rn.mu.Unlock()
	return rn.Role
}

// GetLeaderID returns current known leader ID.
func (rn *RaftNode) GetLeaderID() int {
	rn.mu.Lock()
	defer rn.mu.Unlock()
	return rn.LeaderID
}

// GetLeaderAddr returns the network address of the current leader.
// Returns empty string if no leader is known or if this node is the leader.
func (rn *RaftNode) GetLeaderAddr() string {
	rn.mu.Lock()
	defer rn.mu.Unlock()
	if rn.Role == Leader {
		return "" // we are the leader
	}
	return rn.LeaderAddr
}

// GetTerm returns the current term.
func (rn *RaftNode) GetTerm() int {
	rn.mu.Lock()
	defer rn.mu.Unlock()
	return rn.CurrentTerm
}

// GetLogEntries returns a copy of all Raft log entries.
func (rn *RaftNode) GetLogEntries() []LogEntry {
	rn.mu.Lock()
	defer rn.mu.Unlock()
	result := make([]LogEntry, len(rn.Log.Entries))
	copy(result, rn.Log.Entries)
	return result
}

// GetCommitIndex returns the current commit index.
func (rn *RaftNode) GetCommitIndex() int {
	rn.mu.Lock()
	defer rn.mu.Unlock()
	return rn.CommitIndex
}

// IsLeader returns true if this node is the leader.
func (rn *RaftNode) IsLeader() bool {
	rn.mu.Lock()
	defer rn.mu.Unlock()
	return rn.Role == Leader
}

// Propose submits a new command to the Raft log (leader only).
// Returns the log index and term, or error if not leader.
func (rn *RaftNode) Propose(command json.RawMessage) (int, int, error) {
	rn.mu.Lock()
	defer rn.mu.Unlock()

	if rn.Role != Leader {
		return 0, 0, fmt.Errorf("not the leader")
	}

	entry := LogEntry{
		Term:    rn.CurrentTerm,
		Index:   rn.Log.LastIndex() + 1,
		Command: command,
	}
	rn.Log.Append(entry)
	log.Printf("[Raft %d] Leader appended entry index=%d term=%d", rn.ID, entry.Index, entry.Term)

	// Immediately replicate
	go rn.replicateToAll()

	return entry.Index, entry.Term, nil
}

// ---- Election Logic ----

func (rn *RaftNode) randomElectionTimeout() time.Duration {
	return time.Duration(300+rand.Intn(300)) * time.Millisecond
}

func (rn *RaftNode) resetElectionTimer() {
	// must be called with lock held
	rn.lastContact = time.Now()
	rn.electionTimeout = rn.randomElectionTimeout()
}

func (rn *RaftNode) electionLoop() {
	for {
		select {
		case <-rn.stopCh:
			return
		case <-time.After(50 * time.Millisecond):
			rn.mu.Lock()
			timeout := rn.electionTimeout
			lastContact := rn.lastContact
			isLeader := rn.Role == Leader
			rn.mu.Unlock()

			if !isLeader && time.Since(lastContact) >= timeout {
				rn.startElection()
			}
		}
	}
}

func (rn *RaftNode) startElection() {
	rn.mu.Lock()
	if rn.Role == Leader {
		rn.mu.Unlock()
		return
	}

	rn.Role = Candidate
	rn.CurrentTerm++
	rn.VotedFor = rn.ID
	rn.ElectionsTriggered++
	rn.resetElectionTimer() // Needs to be under lock
	term := rn.CurrentTerm
	lastLogIndex := rn.Log.LastIndex()
	lastLogTerm := rn.Log.LastTerm()

	log.Printf("[Raft %d] Starting election for term %d", rn.ID, term)
	rn.mu.Unlock()

	votes := 1 // vote for self
	voteMu := sync.Mutex{}
	totalNodes := len(rn.Peers) + 1
	majority := totalNodes/2 + 1

	var wg sync.WaitGroup
	for _, peer := range rn.Peers {
		wg.Add(1)
		go func(peer string) {
			defer wg.Done()
			args := RequestVoteArgs{
				Term:         term,
				CandidateID:  rn.ID,
				LastLogIndex: lastLogIndex,
				LastLogTerm:  lastLogTerm,
			}
			reply, err := rn.sendRequestVote(peer, args)
			if err != nil {
				return
			}

			rn.mu.Lock()
			defer rn.mu.Unlock()

			if reply.Term > rn.CurrentTerm {
				rn.stepDown(reply.Term)
				return
			}

			if reply.VoteGranted && rn.Role == Candidate && rn.CurrentTerm == term {
				voteMu.Lock()
				votes++
				v := votes
				voteMu.Unlock()
				if v >= majority {
					rn.becomeLeader()
				}
			}
		}(peer)
	}

	// Don't block forever — use a timeout
	done := make(chan struct{})
	go func() {
		wg.Wait()
		close(done)
	}()

	select {
	case <-done:
	case <-time.After(2 * time.Second):
	}

	rn.mu.Lock()
	if rn.Role == Candidate {
		// election failed, revert to follower
		rn.Role = Follower
		rn.resetElectionTimer()
	}
	rn.mu.Unlock()
}

func (rn *RaftNode) becomeLeader() {
	// must be called with lock held
	if rn.Role != Candidate {
		return
	}
	rn.Role = Leader
	rn.LeaderID = rn.ID
	log.Printf("[Raft %d] Became leader for term %d", rn.ID, rn.CurrentTerm)

	// Initialize leader state
	for _, peer := range rn.Peers {
		rn.NextIndex[peer] = rn.Log.LastIndex() + 1
		rn.MatchIndex[peer] = 0
	}

	// Start heartbeat
	if rn.heartbeatTimer != nil {
		rn.heartbeatTimer.Stop()
	}
	rn.heartbeatTimer = time.NewTicker(200 * time.Millisecond)
	go rn.heartbeatLoop()
}

func (rn *RaftNode) stepDown(newTerm int) {
	// must be called with lock held
	rn.CurrentTerm = newTerm
	rn.Role = Follower
	rn.VotedFor = -1
	rn.resetElectionTimer()
	if rn.heartbeatTimer != nil {
		rn.heartbeatTimer.Stop()
	}
}

// ---- Heartbeat & Replication ----

func (rn *RaftNode) heartbeatLoop() {
	for {
		select {
		case <-rn.stopCh:
			return
		case <-rn.heartbeatTimer.C:
			rn.mu.Lock()
			if rn.Role != Leader {
				rn.mu.Unlock()
				return
			}
			rn.mu.Unlock()
			rn.replicateToAll()
		}
	}
}

func (rn *RaftNode) replicateToAll() {
	for _, peer := range rn.Peers {
		go rn.replicateTo(peer)
	}
}

func (rn *RaftNode) replicateTo(peer string) {
	rn.mu.Lock()
	if rn.Role != Leader {
		rn.mu.Unlock()
		return
	}

	nextIdx := rn.NextIndex[peer]
	prevLogIndex := nextIdx - 1
	prevLogTerm := 0
	if prevLogIndex > 0 {
		entry := rn.Log.GetEntry(prevLogIndex)
		if entry != nil {
			prevLogTerm = entry.Term
		}
	}

	entries := rn.Log.GetEntriesFrom(nextIdx)
	args := AppendEntriesArgs{
		Term:         rn.CurrentTerm,
		LeaderID:     rn.ID,
		LeaderAddr:   rn.SelfAddr,
		PrevLogIndex: prevLogIndex,
		PrevLogTerm:  prevLogTerm,
		Entries:      entries,
		LeaderCommit: rn.CommitIndex,
	}
	rn.mu.Unlock()

	reply, err := rn.sendAppendEntries(peer, args)
	if err != nil {
		return
	}

	rn.mu.Lock()
	defer rn.mu.Unlock()

	if reply.Term > rn.CurrentTerm {
		rn.stepDown(reply.Term)
		return
	}

	if reply.Success {
		if len(entries) > 0 {
			rn.NextIndex[peer] = entries[len(entries)-1].Index + 1
			rn.MatchIndex[peer] = entries[len(entries)-1].Index
			rn.advanceCommitIndex()
		}
	} else {
		// Decrement nextIndex and retry
		if rn.NextIndex[peer] > 1 {
			rn.NextIndex[peer]--
		}
	}
}

func (rn *RaftNode) advanceCommitIndex() {
	// must be called with lock held
	for n := rn.CommitIndex + 1; n <= rn.Log.LastIndex(); n++ {
		entry := rn.Log.GetEntry(n)
		if entry == nil || entry.Term != rn.CurrentTerm {
			continue
		}
		// Count replicas
		replicaCount := 1 // self
		for _, peer := range rn.Peers {
			if rn.MatchIndex[peer] >= n {
				replicaCount++
			}
		}
		majority := (len(rn.Peers)+1)/2 + 1
		if replicaCount >= majority {
			rn.CommitIndex = n
			rn.EntriesCommitted++
		}
	}
	// Signal apply loop
	go rn.triggerApply()
}

func (rn *RaftNode) triggerApply() {
	rn.mu.Lock()
	defer rn.mu.Unlock()
	for rn.LastApplied < rn.CommitIndex {
		rn.LastApplied++
		entry := rn.Log.GetEntry(rn.LastApplied)
		if entry != nil {
			rn.applyCh <- *entry
		}
	}
}

func (rn *RaftNode) applyLoop() {
	for {
		select {
		case <-rn.stopCh:
			return
		case entry := <-rn.applyCh:
			if rn.applyFunc != nil {
				rn.applyFunc(entry)
			}
		}
	}
}

// ---- RPC Handlers (called by HTTP routes) ----

// HandleRequestVote processes an incoming RequestVote RPC.
func (rn *RaftNode) HandleRequestVote(args RequestVoteArgs) RequestVoteReply {
	rn.mu.Lock()
	defer rn.mu.Unlock()

	reply := RequestVoteReply{Term: rn.CurrentTerm, VoteGranted: false}

	if args.Term < rn.CurrentTerm {
		return reply
	}

	if args.Term > rn.CurrentTerm {
		rn.stepDown(args.Term)
	}

	// Check if we can vote for this candidate
	if (rn.VotedFor == -1 || rn.VotedFor == args.CandidateID) &&
		rn.isLogUpToDate(args.LastLogIndex, args.LastLogTerm) {
		rn.VotedFor = args.CandidateID
		reply.VoteGranted = true
		rn.resetElectionTimer()
		log.Printf("[Raft %d] Voted for %d in term %d", rn.ID, args.CandidateID, rn.CurrentTerm)
	}

	reply.Term = rn.CurrentTerm
	return reply
}

func (rn *RaftNode) isLogUpToDate(lastIndex, lastTerm int) bool {
	myLastTerm := rn.Log.LastTerm()
	myLastIndex := rn.Log.LastIndex()
	if lastTerm != myLastTerm {
		return lastTerm > myLastTerm
	}
	return lastIndex >= myLastIndex
}

// HandleAppendEntries processes an incoming AppendEntries RPC.
func (rn *RaftNode) HandleAppendEntries(args AppendEntriesArgs) AppendEntriesReply {
	rn.mu.Lock()
	defer rn.mu.Unlock()

	reply := AppendEntriesReply{Term: rn.CurrentTerm, Success: false}

	if args.Term < rn.CurrentTerm {
		return reply
	}

	if args.Term >= rn.CurrentTerm {
		if args.Term > rn.CurrentTerm {
			rn.stepDown(args.Term)
		} else if rn.Role == Candidate {
			rn.Role = Follower
		}
		rn.LeaderID = args.LeaderID
		// Learn the leader's address from the peer list
		// The leader sends AppendEntries, so the sender is the leader
		rn.LeaderAddr = args.LeaderAddr
	}

	rn.resetElectionTimer()

	// Check log consistency
	if args.PrevLogIndex > 0 {
		entry := rn.Log.GetEntry(args.PrevLogIndex)
		if entry == nil || entry.Term != args.PrevLogTerm {
			reply.Term = rn.CurrentTerm
			return reply
		}
	}

	// Append new entries
	for _, newEntry := range args.Entries {
		existing := rn.Log.GetEntry(newEntry.Index)
		if existing != nil {
			if existing.Term != newEntry.Term {
				rn.Log.TruncateFrom(newEntry.Index)
				rn.Log.Append(newEntry)
			}
			// same term, already have it
		} else {
			rn.Log.Append(newEntry)
		}
	}

	// Update commit index
	if args.LeaderCommit > rn.CommitIndex {
		lastNewIndex := rn.Log.LastIndex()
		if args.LeaderCommit < lastNewIndex {
			rn.CommitIndex = args.LeaderCommit
		} else {
			rn.CommitIndex = lastNewIndex
		}
		go rn.triggerApply()
	}

	reply.Success = true
	reply.Term = rn.CurrentTerm
	return reply
}

// ---- HTTP RPC Senders ----

func (rn *RaftNode) sendRequestVote(peer string, args RequestVoteArgs) (*RequestVoteReply, error) {
	data, err := json.Marshal(args)
	if err != nil {
		return nil, err
	}
	url := fmt.Sprintf("http://%s/raft/requestVote", peer)
	resp, err := rpcClient.Post(url, "application/json", bytes.NewReader(data))
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()

	var reply RequestVoteReply
	if err := json.NewDecoder(resp.Body).Decode(&reply); err != nil {
		return nil, err
	}
	return &reply, nil
}

func (rn *RaftNode) sendAppendEntries(peer string, args AppendEntriesArgs) (*AppendEntriesReply, error) {
	data, err := json.Marshal(args)
	if err != nil {
		return nil, err
	}
	url := fmt.Sprintf("http://%s/raft/appendEntries", peer)
	resp, err := rpcClient.Post(url, "application/json", bytes.NewReader(data))
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()

	var reply AppendEntriesReply
	if err := json.NewDecoder(resp.Body).Decode(&reply); err != nil {
		return nil, err
	}
	return &reply, nil
}
