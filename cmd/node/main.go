package main

import (
	"bytes"
	"encoding/json"
	"fmt"
	"log"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"astrafs/internal/api"
	"astrafs/internal/config"
	"astrafs/internal/deadlock"
	lockpkg "astrafs/internal/lock"
	"astrafs/internal/monitor"
	"astrafs/internal/raft"
	"astrafs/internal/statemachine"
	"astrafs/internal/storage"
	"astrafs/internal/transaction"
)

func main() {
	// Parse configuration
	cfg, err := config.Parse()
	if err != nil {
		log.Fatalf("Configuration error: %v", err)
	}

	log.Printf("=== AstraFS Node %d ===", cfg.ID)
	log.Printf("Listen: %s", cfg.ListenAddr())
	log.Printf("Advertise: %s", cfg.AdvertiseAddr())
	log.Printf("Peers: %v", cfg.Peers)
	log.Printf("Data dir: %s", cfg.DataDir)
	log.Printf("Chunk size: %d bytes", cfg.ChunkSize)
	log.Printf("Replication factor: %d", cfg.ReplicationFactor)

	// Initialize chunk storage
	store, err := storage.NewChunkStore(cfg.DataDir, cfg.ChunkSize)
	if err != nil {
		log.Fatalf("Failed to initialize storage: %v", err)
	}

	// Restore committed metadata and lock ownership before serving requests.
	lockCoord := lockpkg.NewCoordinator(cfg.ID, cfg.Peers)
	sm := statemachine.NewStateMachine()
	sm.OnLockChange = lockCoord.ObserveLock
	raftNode, err := raft.NewRaftNode(cfg.ID, cfg.Peers, cfg.AdvertiseAddr(), cfg.DataDir, func(entry raft.LogEntry) error {
		return sm.Apply(entry.Command)
	})
	if err != nil {
		log.Fatalf("Failed to initialize Raft: %v", err)
	}
	txnCoord := transaction.NewCoordinator()
	lockCoord.GetLeader = func() string {
		if raftNode.IsLeader() {
			return cfg.AdvertiseAddr()
		}
		return raftNode.GetLeaderAddr()
	}

	// Initialize metrics
	metrics := monitor.NewMetrics()

	// Initialize deadlock detector (leader runs periodic detection)
	deadlockDetector := deadlock.NewWaitForGraph(func(victimNodeID int) {
		if !raftNode.IsLeader() {
			return
		}
		log.Printf("[Main] Deadlock victim: node %d — broadcasting abort signal", victimNodeID)

		client := &http.Client{Timeout: 2 * time.Second}
		data, _ := json.Marshal(map[string]int{"victimNodeId": victimNodeID})

		// Send to all peers
		for _, peer := range cfg.Peers {
			url := fmt.Sprintf("http://%s/internal/lock/abort", peer)
			resp, err := client.Post(url, "application/json", bytes.NewReader(data))
			if err == nil {
				resp.Body.Close()
			}
		}

		// Also send to self (in case the leader itself is the victim)
		url := fmt.Sprintf("http://%s/internal/lock/abort", cfg.AdvertiseAddr())
		resp, err := client.Post(url, "application/json", bytes.NewReader(data))
		if err == nil {
			resp.Body.Close()
		}
	})

	// Build API handler
	handler := &api.Handler{
		NodeID:     cfg.ID,
		Addr:       cfg.AdvertiseAddr(),
		Peers:      cfg.Peers,
		Raft:       raftNode,
		SM:         sm,
		Store:      store,
		LockCoord:  lockCoord,
		Deadlock:   deadlockDetector,
		TxnCoord:   txnCoord,
		Metrics:    metrics,
		ReplFactor: cfg.ReplicationFactor,
	}

	router := handler.NewRouter()

	// Start Raft engine
	raftNode.Start()

	// Start deadlock detection (only effective on leader, but safe to run on all)
	deadlockDetector.StartPeriodicDetection(2 * time.Second)

	// Start HTTP server
	listenAddr := cfg.ListenAddr()
	server := &http.Server{
		Addr:    listenAddr,
		Handler: router,
	}

	go func() {
		log.Printf("[Main] HTTP server listening on %s", listenAddr)
		if err := server.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			log.Fatalf("HTTP server error: %v", err)
		}
	}()

	// Print helpful usage info
	fmt.Println()
	fmt.Printf("  Upload:   curl -X POST -F 'file=@myfile.txt' http://%s/upload\n", cfg.AdvertiseAddr())
	fmt.Printf("  Files:    curl http://%s/files\n", cfg.AdvertiseAddr())
	fmt.Printf("  Download: curl http://%s/download/myfile.txt -o myfile.txt\n", cfg.AdvertiseAddr())
	fmt.Printf("  Status:   curl http://%s/status\n", cfg.AdvertiseAddr())
	fmt.Printf("  Health:   curl http://%s/health\n", cfg.AdvertiseAddr())
	fmt.Println()

	// Wait for interrupt signal
	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)
	<-sigCh

	log.Println("[Main] Shutting down...")
	raftNode.Stop()
	deadlockDetector.Stop()
	log.Println("[Main] Goodbye.")
}
