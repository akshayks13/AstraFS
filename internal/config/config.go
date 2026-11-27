package config

import (
	"flag"
	"fmt"
	"net"
	"strconv"
	"strings"
)

// NodeConfig holds all configuration for an AstraFS node.
type NodeConfig struct {
	ID                int
	Host              string
	Port              int
	Peers             []string // "host:port" of other nodes
	DataDir           string
	ChunkSize         int // bytes
	ReplicationFactor int
}

// Parse reads CLI flags and returns a NodeConfig.
func Parse() (*NodeConfig, error) {
	id := flag.Int("id", 0, "Unique node ID (required)")
	host := flag.String("host", "0.0.0.0", "Host/IP to bind to (use your machine's LAN IP for multi-machine)")
	port := flag.Int("port", 8000, "HTTP listen port")
	peers := flag.String("peers", "", "Comma-separated peer addresses (host:port)")
	dataDir := flag.String("data-dir", "./data", "Directory for chunk storage")
	chunkSize := flag.Int("chunk-size", 1024*1024, "Chunk size in bytes (default 1MB)") // Can modify to 1024 for testing
	replicationFactor := flag.Int("replication-factor", 3, "Number of replicas per chunk")

	flag.Parse()

	if *id <= 0 {
		return nil, fmt.Errorf("--id is required and must be > 0")
	}

	if *port < 1 || *port > 65535 || *chunkSize <= 0 || *replicationFactor <= 0 {
		return nil, fmt.Errorf("provide a valid port and positive chunk size and replication factor")
	}
	cfg := &NodeConfig{
		ID:                *id,
		Host:              *host,
		Port:              *port,
		DataDir:           *dataDir,
		ChunkSize:         *chunkSize,
		ReplicationFactor: *replicationFactor,
	}
	seen := map[string]bool{cfg.AdvertiseAddr(): true}
	if *peers != "" {
		for _, value := range strings.Split(*peers, ",") {
			host, port, err := net.SplitHostPort(strings.TrimSpace(value))
			n, numberErr := strconv.Atoi(port)
			if err != nil || host == "" || numberErr != nil || n < 1 || n > 65535 {
				return nil, fmt.Errorf("invalid peer address %q", value)
			}
			peer := net.JoinHostPort(strings.ToLower(host), strconv.Itoa(n))
			if seen[peer] {
				return nil, fmt.Errorf("duplicate or local peer address %q", value)
			}
			seen[peer] = true
			cfg.Peers = append(cfg.Peers, peer)
		}
	}
	return cfg, nil
}

// ListenAddr returns the address to bind the HTTP server to.
func (c *NodeConfig) ListenAddr() string {
	return net.JoinHostPort(c.Host, strconv.Itoa(c.Port))
}

// AdvertiseAddr returns the address this node advertises to peers.
// If host is 0.0.0.0, it uses localhost for local testing.
func (c *NodeConfig) AdvertiseAddr() string {
	host := c.Host
	if host == "0.0.0.0" || host == "" {
		host = "localhost"
	}
	return net.JoinHostPort(strings.ToLower(host), strconv.Itoa(c.Port))
}
