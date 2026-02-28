package main

import (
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
	log.Printf("Port: %d", cfg.Port)
	log.Printf("Peers: %v", cfg.Peers)
	log.Printf("Data dir: %s", cfg.DataDir)
	log.Printf("Chunk size: %d bytes", cfg.ChunkSize)
	log.Printf("Replication factor: %d", cfg.ReplicationFactor)

	// Initialize chunk storage
	store, err := storage.NewChunkStore(cfg.DataDir, cfg.ChunkSize)
	if err != nil {
		log.Fatalf("Failed to initialize storage: %v", err)
	}

	// Initialize state machine
	sm := statemachine.NewStateMachine()

	// Initialize Raft with callback to apply committed entries to state machine
	raftNode := raft.NewRaftNode(cfg.ID, cfg.Peers, func(entry raft.LogEntry) {
		sm.Apply(entry.Command)
	})

	// Initialize 2PC coordinator
	txnCoord := transaction.NewCoordinator()

	// Initialize Ricart-Agrawala lock coordinator
	lockCoord := lockpkg.NewCoordinator(cfg.ID, cfg.Peers)

	// Initialize metrics
	metrics := monitor.NewMetrics()

	// Initialize deadlock detector (leader runs periodic detection)
	deadlockDetector := deadlock.NewWaitForGraph(func(victimNodeID int) {
		log.Printf("[Main] Deadlock victim: node %d — releasing its locks", victimNodeID)
		// In a full implementation, this would trigger lock release via Raft
	})

	// Build API handler
	handler := &api.Handler{
		NodeID:     cfg.ID,
		Addr:       fmt.Sprintf(":%d", cfg.Port),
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
	addr := cfg.SelfAddr()
	server := &http.Server{
		Addr:    addr,
		Handler: router,
	}

	go func() {
		log.Printf("[Main] HTTP server listening on %s", addr)
		if err := server.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			log.Fatalf("HTTP server error: %v", err)
		}
	}()

	// Wait for interrupt signal
	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)
	<-sigCh

	log.Println("[Main] Shutting down...")
	raftNode.Stop()
	deadlockDetector.Stop()
	log.Println("[Main] Goodbye.")
}
