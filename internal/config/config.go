package config

import (
	"flag"
	"fmt"
	"strings"
)

// NodeConfig holds all configuration for an AstraFS node.
type NodeConfig struct {
	ID                int
	Port              int
	Peers             []string // "host:port" of other nodes
	DataDir           string
	ChunkSize         int // bytes
	ReplicationFactor int
}

// Parse reads CLI flags and returns a NodeConfig.
func Parse() (*NodeConfig, error) {
	id := flag.Int("id", 0, "Unique node ID (required)")
	port := flag.Int("port", 8000, "HTTP listen port")
	peers := flag.String("peers", "", "Comma-separated peer addresses (host:port)")
	dataDir := flag.String("data-dir", "./data", "Directory for chunk storage")
	chunkSize := flag.Int("chunk-size", 1024*1024, "Chunk size in bytes (default 1MB)")
	replicationFactor := flag.Int("replication-factor", 3, "Number of replicas per chunk")

	flag.Parse()

	if *id == 0 {
		return nil, fmt.Errorf("--id is required and must be > 0")
	}

	var peerList []string
	if *peers != "" {
		peerList = strings.Split(*peers, ",")
		for i, p := range peerList {
			peerList[i] = strings.TrimSpace(p)
		}
	}

	return &NodeConfig{
		ID:                *id,
		Port:              *port,
		Peers:             peerList,
		DataDir:           *dataDir,
		ChunkSize:         *chunkSize,
		ReplicationFactor: *replicationFactor,
	}, nil
}

// SelfAddr returns the address this node listens on.
func (c *NodeConfig) SelfAddr() string {
	return fmt.Sprintf(":%d", c.Port)
}
