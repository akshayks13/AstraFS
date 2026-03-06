package monitor

import (
	"encoding/json"
	"log"
	"sync"
	"time"
)

// Metrics holds runtime metrics for the node.
type Metrics struct {
	mu sync.Mutex

	StartTime             time.Time `json:"startTime"`
	RequestsServed        int64     `json:"requestsServed"`
	UploadsCompleted      int64     `json:"uploadsCompleted"`
	DownloadsCompleted    int64     `json:"downloadsCompleted"`
	DeletesCompleted      int64     `json:"deletesCompleted"`
	LocksAcquired         int64     `json:"locksAcquired"`
	LocksReleased         int64     `json:"locksReleased"`
	ElectionsTriggered    int64     `json:"electionsTriggered"`
	ReplicationsSucceeded int64     `json:"replicationsSucceeded"`
	ReplicationsFailed    int64     `json:"replicationsFailed"`
}

// NewMetrics creates a new metrics instance.
func NewMetrics() *Metrics {
	return &Metrics{
		StartTime: time.Now(),
	}
}

// Inc increments a metric by name.
func (m *Metrics) Inc(name string) {
	m.mu.Lock()
	defer m.mu.Unlock()

	switch name {
	case "requests":
		m.RequestsServed++
	case "uploads":
		m.UploadsCompleted++
	case "downloads":
		m.DownloadsCompleted++
	case "deletes":
		m.DeletesCompleted++
	case "locks_acquired":
		m.LocksAcquired++
	case "locks_released":
		m.LocksReleased++
	case "elections":
		m.ElectionsTriggered++
	case "replications_succeeded":
		m.ReplicationsSucceeded++
	case "replications_failed":
		m.ReplicationsFailed++
	default:
		log.Printf("[Metrics] Unknown metric: %s", name)
	}
}

// Snapshot returns a JSON-serializable copy of current metrics.
func (m *Metrics) Snapshot() map[string]interface{} {
	m.mu.Lock()
	defer m.mu.Unlock()

	return map[string]interface{}{
		"startTime":             m.StartTime.Format(time.RFC3339),
		"uptimeSeconds":         time.Since(m.StartTime).Seconds(),
		"requestsServed":        m.RequestsServed,
		"uploadsCompleted":      m.UploadsCompleted,
		"downloadsCompleted":    m.DownloadsCompleted,
		"deletesCompleted":      m.DeletesCompleted,
		"locksAcquired":         m.LocksAcquired,
		"locksReleased":         m.LocksReleased,
		"electionsTriggered":    m.ElectionsTriggered,
		"replicationsSucceeded": m.ReplicationsSucceeded,
		"replicationsFailed":    m.ReplicationsFailed,
	}
}

// ToJSON returns the metrics as a JSON byte slice.
func (m *Metrics) ToJSON() []byte {
	data, _ := json.MarshalIndent(m.Snapshot(), "", "  ")
	return data
}

// NodeStatus represents the status of a single node.
type NodeStatus struct {
	NodeID     int                    `json:"nodeId"`
	Role       string                 `json:"role"`
	Term       int                    `json:"term"`
	LeaderID   int                    `json:"leaderId"`
	PeerCount  int                    `json:"peerCount"`
	FilesCount int                    `json:"filesCount"`
	LocksCount int                    `json:"locksCount"`
	Metrics    map[string]interface{} `json:"metrics"`
}
