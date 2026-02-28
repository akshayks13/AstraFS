package raft

import "encoding/json"

// LogEntry represents a single entry in the Raft log.
type LogEntry struct {
	Term    int             `json:"term"`
	Index   int             `json:"index"`
	Command json.RawMessage `json:"command"` // JSON-encoded state machine command
}

// Log manages an ordered list of Raft log entries.
type Log struct {
	Entries []LogEntry
}

// NewLog creates an empty log.
func NewLog() *Log {
	return &Log{
		Entries: make([]LogEntry, 0),
	}
}

// LastIndex returns the index of the last entry, or 0 if empty.
func (l *Log) LastIndex() int {
	if len(l.Entries) == 0 {
		return 0
	}
	return l.Entries[len(l.Entries)-1].Index
}

// LastTerm returns the term of the last entry, or 0 if empty.
func (l *Log) LastTerm() int {
	if len(l.Entries) == 0 {
		return 0
	}
	return l.Entries[len(l.Entries)-1].Term
}

// Append adds an entry to the log.
func (l *Log) Append(entry LogEntry) {
	l.Entries = append(l.Entries, entry)
}

// GetEntry returns the entry at the given index (1-based), or nil if not found.
func (l *Log) GetEntry(index int) *LogEntry {
	for i := range l.Entries {
		if l.Entries[i].Index == index {
			return &l.Entries[i]
		}
	}
	return nil
}

// GetEntriesFrom returns all entries from the given index onward (inclusive, 1-based).
func (l *Log) GetEntriesFrom(index int) []LogEntry {
	for i, e := range l.Entries {
		if e.Index >= index {
			result := make([]LogEntry, len(l.Entries)-i)
			copy(result, l.Entries[i:])
			return result
		}
	}
	return nil
}

// TruncateFrom removes all entries from the given index onward (inclusive).
func (l *Log) TruncateFrom(index int) {
	for i, e := range l.Entries {
		if e.Index >= index {
			l.Entries = l.Entries[:i]
			return
		}
	}
}

// Len returns the number of entries.
func (l *Log) Len() int {
	return len(l.Entries)
}
