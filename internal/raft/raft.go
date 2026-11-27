package raft

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"math/rand"
	"net"
	"net/http"
	"path/filepath"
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
type ApplyFunc func(entry LogEntry) error

var (
	ErrNotLeader     = errors.New("no writable Raft leader")
	ErrCommitUnknown = errors.New("metadata commit not confirmed; check the file state before retrying")
)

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

	statePath       string
	storageFailed   bool
	waiters         map[int]chan error
	replicating     map[string]int
	applyFunc       ApplyFunc
	lastContact     time.Time
	electionTimeout time.Duration
	stopCh          chan struct{}

	// Metrics
	ElectionsTriggered int
	EntriesCommitted   int
}

// NewRaftNode creates a new Raft node. selfAddr is this node's "host:port" for peers to reach it.
func NewRaftNode(id int, peers []string, selfAddr, dataDir string, applyFunc ApplyFunc) (*RaftNode, error) {
	rn := &RaftNode{
		ID:          id,
		Peers:       peers,
		SelfAddr:    selfAddr,
		VotedFor:    -1,
		Log:         NewLog(),
		Role:        Follower,
		LeaderID:    -1,
		NextIndex:   make(map[string]int),
		MatchIndex:  make(map[string]int),
		statePath:   filepath.Join(dataDir, "raft-state.json"),
		waiters:     make(map[int]chan error),
		replicating: make(map[string]int),
		applyFunc:   applyFunc,
		stopCh:      make(chan struct{}),
	}
	if err := rn.load(); err != nil {
		return nil, fmt.Errorf("load Raft state: %w", err)
	}
	return rn, nil
}

// Start begins the Raft election and replication loops.
func (rn *RaftNode) Start() {
	rn.mu.Lock()
	rn.resetElectionTimer()
	term := rn.CurrentTerm
	rn.mu.Unlock()

	log.Printf("[Raft %d] Started as Follower, term=%d", rn.ID, term)
	go rn.electionLoop()
	go rn.heartbeatLoop()
}

// Stop stops new elections and proposals and releases any pending callers.
func (rn *RaftNode) Stop() {
	rn.mu.Lock()
	defer rn.mu.Unlock()
	close(rn.stopCh)
	rn.loseLeadership()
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

// Propose waits for the leader to durably commit and apply this specific command.
func (rn *RaftNode) Propose(ctx context.Context, command json.RawMessage) error {
	rn.mu.Lock()
	if rn.Role != Leader || rn.storageFailed {
		rn.mu.Unlock()
		return ErrNotLeader
	}
	if err := ctx.Err(); err != nil {
		rn.mu.Unlock()
		return err
	}

	index := rn.Log.LastIndex() + 1
	rn.Log.Append(LogEntry{Term: rn.CurrentTerm, Index: index, Command: command})
	if !rn.persist() {
		rn.mu.Unlock()
		return ErrCommitUnknown
	}
	result := make(chan error, 1)
	rn.waiters[index] = result
	rn.advanceCommitIndex()
	rn.mu.Unlock()
	rn.replicateToAll()

	select {
	case err := <-result:
		return err
	case <-ctx.Done():
		rn.mu.Lock()
		defer rn.mu.Unlock()
		select {
		case err := <-result:
			return err
		default:
			if rn.waiters[index] == result {
				delete(rn.waiters, index)
			}
			return ErrCommitUnknown
		}
	}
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
	ticker := time.NewTicker(50 * time.Millisecond)
	defer ticker.Stop()
	for {
		select {
		case <-rn.stopCh:
			return
		case <-ticker.C:
			rn.startElection()
		}
	}
}

func (rn *RaftNode) startElection() {
	rn.mu.Lock()
	if rn.Role != Follower || rn.storageFailed || time.Since(rn.lastContact) < rn.electionTimeout || rn.stopped() {
		rn.mu.Unlock()
		return
	}

	rn.Role = Candidate
	rn.LeaderID, rn.LeaderAddr = -1, ""
	rn.CurrentTerm++
	rn.VotedFor = rn.ID
	rn.ElectionsTriggered++
	rn.resetElectionTimer()
	if !rn.persist() {
		rn.mu.Unlock()
		return
	}
	args := RequestVoteArgs{
		Term: rn.CurrentTerm, CandidateID: rn.ID,
		LastLogIndex: rn.Log.LastIndex(), LastLogTerm: rn.Log.LastTerm(),
	}
	log.Printf("[Raft %d] Starting election for term %d", rn.ID, args.Term)
	votes := 1
	majority := (len(rn.Peers)+1)/2 + 1
	if votes >= majority {
		rn.becomeLeader()
		rn.mu.Unlock()
		return
	}
	rn.mu.Unlock()

	var requests sync.WaitGroup
	for _, peer := range rn.Peers {
		requests.Add(1)
		go func(peer string) {
			defer requests.Done()
			reply, err := rn.sendRequestVote(peer, args)
			if err != nil {
				return
			}
			rn.mu.Lock()
			defer rn.mu.Unlock()
			if rn.storageFailed || rn.stopped() {
				return
			}
			if reply.Term > rn.CurrentTerm {
				rn.stepDown(reply.Term)
				rn.persist()
				return
			}
			if rn.Role == Candidate && rn.CurrentTerm == args.Term && reply.Term == args.Term && reply.VoteGranted {
				votes++
				if votes >= majority {
					rn.becomeLeader()
				}
			}
		}(peer)
	}
	requests.Wait()

	rn.mu.Lock()
	defer rn.mu.Unlock()
	if rn.Role == Candidate && rn.CurrentTerm == args.Term {
		rn.loseLeadership()
		rn.resetElectionTimer()
	}
}

func (rn *RaftNode) becomeLeader() {
	rn.Role = Leader
	rn.LeaderID = rn.ID
	for _, peer := range rn.Peers {
		rn.NextIndex[peer] = rn.Log.LastIndex() + 1
		rn.MatchIndex[peer] = 0
	}

	// A current-term entry lets the leader commit any prior entries it inherited.
	rn.Log.Append(LogEntry{Term: rn.CurrentTerm, Index: rn.Log.LastIndex() + 1, Command: json.RawMessage("null")})
	if rn.persist() {
		log.Printf("[Raft %d] Became leader for term %d", rn.ID, rn.CurrentTerm)
		rn.advanceCommitIndex()
		go rn.replicateToAll()
	}
}

func (rn *RaftNode) loseLeadership() {
	rn.Role = Follower
	rn.LeaderID, rn.LeaderAddr = -1, ""
	for index, waiter := range rn.waiters {
		waiter <- ErrCommitUnknown
		delete(rn.waiters, index)
	}
}

func (rn *RaftNode) stepDown(newTerm int) {
	rn.loseLeadership()
	rn.CurrentTerm = newTerm
	rn.VotedFor = -1
	rn.resetElectionTimer()
}

func (rn *RaftNode) stopped() bool {
	select {
	case <-rn.stopCh:
		return true
	default:
		return false
	}
}

func (rn *RaftNode) heartbeatLoop() {
	ticker := time.NewTicker(200 * time.Millisecond)
	defer ticker.Stop()
	for {
		select {
		case <-rn.stopCh:
			return
		case <-ticker.C:
			if rn.IsLeader() {
				rn.replicateToAll()
			}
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
	term := rn.CurrentTerm
	if rn.Role != Leader || rn.replicating[peer] == term {
		rn.mu.Unlock()
		return
	}
	rn.replicating[peer] = term

	next := rn.NextIndex[peer]
	previousTerm := 0
	if entry := rn.Log.GetEntry(next - 1); entry != nil {
		previousTerm = entry.Term
	}
	args := AppendEntriesArgs{
		Term: term, LeaderID: rn.ID, LeaderAddr: rn.SelfAddr,
		PrevLogIndex: next - 1, PrevLogTerm: previousTerm,
		Entries: rn.Log.GetEntriesFrom(next), LeaderCommit: rn.CommitIndex,
	}
	rn.mu.Unlock()
	reply, err := rn.sendAppendEntries(peer, args)

	rn.mu.Lock()
	defer rn.mu.Unlock()
	if rn.replicating[peer] == term {
		delete(rn.replicating, peer)
	}
	if err != nil || rn.stopped() || rn.storageFailed {
		return
	}
	if reply.Term > rn.CurrentTerm {
		rn.stepDown(reply.Term)
		rn.persist()
		return
	}
	if rn.Role != Leader || rn.CurrentTerm != term {
		return
	}
	if reply.Success {
		matched := args.PrevLogIndex + len(args.Entries)
		rn.MatchIndex[peer] = matched
		rn.NextIndex[peer] = matched + 1
		rn.advanceCommitIndex()
		return
	}
	rn.NextIndex[peer] = max(rn.MatchIndex[peer]+1, min(next-1, reply.ConflictIndex))
}

func (rn *RaftNode) advanceCommitIndex() {
	for index := rn.Log.LastIndex(); index > rn.CommitIndex; index-- {
		entry := rn.Log.GetEntry(index)
		if entry.Term != rn.CurrentTerm {
			break
		}
		replicas := 1
		for _, peer := range rn.Peers {
			if rn.MatchIndex[peer] >= index {
				replicas++
			}
		}
		if replicas >= (len(rn.Peers)+1)/2+1 {
			previous := rn.CommitIndex
			rn.CommitIndex = index
			if rn.persist() {
				rn.EntriesCommitted += index - previous
				rn.applyCommitted()
			} else {
				rn.CommitIndex = previous
			}
			return
		}
	}
}

func (rn *RaftNode) applyCommitted() {
	for rn.LastApplied < rn.CommitIndex {
		rn.LastApplied++
		entry := rn.Log.GetEntry(rn.LastApplied)
		var err error
		if rn.applyFunc != nil && string(entry.Command) != "null" {
			err = rn.applyFunc(*entry)
		}
		if waiter := rn.waiters[entry.Index]; waiter != nil {
			waiter <- err
			delete(rn.waiters, entry.Index)
		}
	}
}

// ---- RPC Handlers (called by HTTP routes) ----

// HandleRequestVote processes an incoming RequestVote RPC.
func (rn *RaftNode) HandleRequestVote(args RequestVoteArgs) RequestVoteReply {
	rn.mu.Lock()
	defer rn.mu.Unlock()

	reply := RequestVoteReply{Term: rn.CurrentTerm}
	if args.Term < rn.CurrentTerm || rn.storageFailed || rn.stopped() {
		return reply
	}
	changed := args.Term > rn.CurrentTerm
	if changed {
		rn.stepDown(args.Term)
	}
	if (rn.VotedFor == -1 || rn.VotedFor == args.CandidateID) &&
		rn.isLogUpToDate(args.LastLogIndex, args.LastLogTerm) {
		changed = changed || rn.VotedFor != args.CandidateID
		rn.VotedFor = args.CandidateID
		reply.VoteGranted = true
		rn.resetElectionTimer()
	}
	if changed && !rn.persist() {
		reply.VoteGranted = false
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

	reply := AppendEntriesReply{Term: rn.CurrentTerm}
	if args.Term < rn.CurrentTerm || rn.storageFailed || rn.stopped() {
		return reply
	}
	if args.Term > rn.CurrentTerm {
		rn.stepDown(args.Term)
		reply.Term = rn.CurrentTerm
		if !rn.persist() {
			return reply
		}
	} else if rn.Role != Follower {
		rn.loseLeadership()
	}
	rn.LeaderID, rn.LeaderAddr = args.LeaderID, args.LeaderAddr
	rn.resetElectionTimer()

	if args.PrevLogIndex > 0 {
		entry := rn.Log.GetEntry(args.PrevLogIndex)
		if entry == nil {
			reply.ConflictIndex = rn.Log.LastIndex() + 1
			return reply
		}
		if entry.Term != args.PrevLogTerm {
			reply.ConflictIndex = entry.Index
			for reply.ConflictIndex > 1 && rn.Log.GetEntry(reply.ConflictIndex-1).Term == entry.Term {
				reply.ConflictIndex--
			}
			return reply
		}
	}

	if args.PrevLogIndex < 0 || (args.PrevLogIndex == 0 && args.PrevLogTerm != 0) {
		return reply
	}
	previousTerm := args.PrevLogTerm
	for i, entry := range args.Entries {
		if entry.Index != args.PrevLogIndex+i+1 || !json.Valid(entry.Command) ||
			entry.Term < max(previousTerm, 1) || entry.Term > args.Term {
			return reply
		}
		previousTerm = entry.Term
	}

	changed := false
	for _, entry := range args.Entries {
		existing := rn.Log.GetEntry(entry.Index)
		if existing != nil && existing.Term == entry.Term {
			continue
		}
		if entry.Index <= rn.CommitIndex {
			return reply
		}
		rn.Log.TruncateFrom(entry.Index)
		rn.Log.Append(entry)
		changed = true
	}

	matched := args.PrevLogIndex + len(args.Entries)
	previousCommit := rn.CommitIndex
	newCommit := min(args.LeaderCommit, matched)
	if newCommit > previousCommit {
		rn.CommitIndex = newCommit
		changed = true
	}
	if changed && !rn.persist() {
		rn.CommitIndex = previousCommit
		return reply
	}
	rn.applyCommitted()
	reply.Success = true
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
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("Raft RPC returned HTTP %d", resp.StatusCode)
	}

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
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("Raft RPC returned HTTP %d", resp.StatusCode)
	}

	var reply AppendEntriesReply
	if err := json.NewDecoder(resp.Body).Decode(&reply); err != nil {
		return nil, err
	}
	return &reply, nil
}
