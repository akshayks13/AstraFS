package raft

// RequestVoteArgs is the argument struct for the RequestVote RPC.
type RequestVoteArgs struct {
	Term         int `json:"term"`
	CandidateID  int `json:"candidateId"`
	LastLogIndex int `json:"lastLogIndex"`
	LastLogTerm  int `json:"lastLogTerm"`
}

// RequestVoteReply is the reply struct for the RequestVote RPC.
type RequestVoteReply struct {
	Term        int  `json:"term"`
	VoteGranted bool `json:"voteGranted"`
}

// AppendEntriesArgs is the argument struct for the AppendEntries RPC.
type AppendEntriesArgs struct {
	Term         int        `json:"term"`
	LeaderID     int        `json:"leaderId"`
	LeaderAddr   string     `json:"leaderAddr"`
	PrevLogIndex int        `json:"prevLogIndex"`
	PrevLogTerm  int        `json:"prevLogTerm"`
	Entries      []LogEntry `json:"entries"`
	LeaderCommit int        `json:"leaderCommit"`
}

// AppendEntriesReply is the reply struct for the AppendEntries RPC.
type AppendEntriesReply struct {
	ConflictIndex int  `json:"conflictIndex,omitempty"`
	Term          int  `json:"term"`
	Success       bool `json:"success"`
}
