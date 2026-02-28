package api

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"net/http"
	"strings"
	"time"

	"astrafs/internal/deadlock"
	"astrafs/internal/lock"
	"astrafs/internal/monitor"
	"astrafs/internal/raft"
	"astrafs/internal/statemachine"
	"astrafs/internal/storage"
	"astrafs/internal/transaction"

	"github.com/gorilla/mux"
)

// Handler holds references to all system components and exposes HTTP endpoints.
type Handler struct {
	NodeID     int
	Addr       string // this node's address (host:port or :port)
	Peers      []string
	Raft       *raft.RaftNode
	SM         *statemachine.StateMachine
	Store      *storage.ChunkStore
	LockCoord  *lock.Coordinator
	Deadlock   *deadlock.WaitForGraph
	TxnCoord   *transaction.Coordinator
	Metrics    *monitor.Metrics
	ReplFactor int
}

// NewRouter creates a mux.Router with all endpoints registered.
func (h *Handler) NewRouter() *mux.Router {
	r := mux.NewRouter()

	// Client endpoints
	r.HandleFunc("/upload", h.handleUpload).Methods("POST")
	r.HandleFunc("/download/{filename}", h.handleDownload).Methods("GET")
	r.HandleFunc("/delete/{filename}", h.handleDelete).Methods("DELETE", "POST")
	r.HandleFunc("/files", h.handleListFiles).Methods("GET")
	r.HandleFunc("/lock/{filename}", h.handleLock).Methods("POST")
	r.HandleFunc("/unlock/{filename}", h.handleUnlock).Methods("POST")

	// Raft internal RPCs
	r.HandleFunc("/raft/requestVote", h.handleRaftRequestVote).Methods("POST")
	r.HandleFunc("/raft/appendEntries", h.handleRaftAppendEntries).Methods("POST")

	// 2PC internal RPCs
	r.HandleFunc("/transaction/prepare", h.handleTxnPrepare).Methods("POST")
	r.HandleFunc("/transaction/commit", h.handleTxnCommit).Methods("POST")

	// Lock internal RPCs
	r.HandleFunc("/lock/request", h.handleLockRequest).Methods("POST")
	r.HandleFunc("/lock/reply", h.handleLockReply).Methods("POST")

	// Monitoring
	r.HandleFunc("/status", h.handleStatus).Methods("GET")
	r.HandleFunc("/metrics", h.handleMetrics).Methods("GET")

	// Middleware to count requests
	r.Use(func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			h.Metrics.Inc("requests")
			next.ServeHTTP(w, r)
		})
	})

	return r
}

// ---- Client Endpoints ----

func (h *Handler) handleUpload(w http.ResponseWriter, r *http.Request) {
	if !h.Raft.IsLeader() {
		h.redirectToLeader(w, r)
		return
	}

	// Parse multipart form
	if err := r.ParseMultipartForm(64 << 20); err != nil { // 64MB max
		http.Error(w, "Failed to parse form: "+err.Error(), http.StatusBadRequest)
		return
	}

	file, header, err := r.FormFile("file")
	if err != nil {
		http.Error(w, "Missing 'file' field: "+err.Error(), http.StatusBadRequest)
		return
	}
	defer file.Close()

	fileName := header.Filename
	log.Printf("[API] Upload request for: %s (%d bytes)", fileName, header.Size)

	// Check if file is locked by another node
	if h.SM.IsLocked(fileName) && !h.SM.IsLockedBy(fileName, h.NodeID) {
		http.Error(w, "File is locked by another node", http.StatusConflict)
		return
	}

	// Read file data
	fileData, err := io.ReadAll(file)
	if err != nil {
		http.Error(w, "Failed to read file: "+err.Error(), http.StatusInternalServerError)
		return
	}

	// Split into chunks
	chunks, err := h.Store.SplitFile(fileName, bytes.NewReader(fileData))
	if err != nil {
		http.Error(w, "Failed to split file: "+err.Error(), http.StatusInternalServerError)
		return
	}

	// Determine replica targets
	replicas := h.selectReplicas()

	// Store chunks locally first
	for _, chunk := range chunks {
		if err := h.Store.StoreChunkDirect(chunk.ChunkID, chunk.Data); err != nil {
			http.Error(w, "Failed to store chunk locally: "+err.Error(), http.StatusInternalServerError)
			return
		}
	}

	// Replicate to peers using 2PC
	chunkLocs := make(map[string][]string)
	for _, chunk := range chunks {
		txnID := fmt.Sprintf("txn-%s-%s-%d", fileName, chunk.ChunkID, time.Now().UnixNano())

		if len(replicas) > 0 {
			if err := h.TxnCoord.ReplicateChunk(txnID, chunk.ChunkID, chunk.Data, replicas); err != nil {
				log.Printf("[API] Warning: replication failed for chunk %s: %v", chunk.ChunkID, err)
				// Continue — at least we have local copy
			}
		}

		locs := []string{h.Addr}
		for _, r := range replicas {
			locs = append(locs, r)
		}
		chunkLocs[chunk.ChunkID] = locs
	}

	// Build file metadata
	chunkIDs := make([]string, len(chunks))
	for i, c := range chunks {
		chunkIDs[i] = c.ChunkID
	}

	fileMeta := statemachine.FileMeta{
		FileName:  fileName,
		ChunkIDs:  chunkIDs,
		ChunkLocs: chunkLocs,
		Size:      int64(len(fileData)),
	}

	// Propose to Raft
	cmd, err := statemachine.BuildCommand(statemachine.CmdPutFile, statemachine.PutFilePayload{FileMeta: fileMeta})
	if err != nil {
		http.Error(w, "Failed to build command: "+err.Error(), http.StatusInternalServerError)
		return
	}

	_, _, err = h.Raft.Propose(cmd)
	if err != nil {
		http.Error(w, "Failed to propose: "+err.Error(), http.StatusInternalServerError)
		return
	}

	// Wait briefly for commit
	time.Sleep(500 * time.Millisecond)

	h.Metrics.Inc("uploads")
	json.NewEncoder(w).Encode(map[string]interface{}{
		"status":   "success",
		"fileName": fileName,
		"chunks":   len(chunks),
		"size":     len(fileData),
		"replicas": len(replicas) + 1,
	})
}

func (h *Handler) handleDownload(w http.ResponseWriter, r *http.Request) {
	vars := mux.Vars(r)
	fileName := vars["filename"]

	fileMeta := h.SM.GetFile(fileName)
	if fileMeta == nil {
		http.Error(w, "File not found", http.StatusNotFound)
		return
	}

	// Reassemble chunks
	var buf bytes.Buffer
	for _, chunkID := range fileMeta.ChunkIDs {
		data, err := h.Store.GetChunk(chunkID)
		if err != nil {
			// Try fetching from a replica
			data, err = h.fetchChunkFromReplica(chunkID, fileMeta.ChunkLocs[chunkID])
			if err != nil {
				http.Error(w, fmt.Sprintf("Failed to get chunk %s: %v", chunkID, err), http.StatusInternalServerError)
				return
			}
		}
		buf.Write(data)
	}

	h.Metrics.Inc("downloads")
	w.Header().Set("Content-Disposition", fmt.Sprintf("attachment; filename=%q", fileName))
	w.Header().Set("Content-Type", "application/octet-stream")
	w.Header().Set("Content-Length", fmt.Sprintf("%d", buf.Len()))
	w.Write(buf.Bytes())
}

func (h *Handler) handleDelete(w http.ResponseWriter, r *http.Request) {
	if !h.Raft.IsLeader() {
		h.redirectToLeader(w, r)
		return
	}

	vars := mux.Vars(r)
	fileName := vars["filename"]

	fileMeta := h.SM.GetFile(fileName)
	if fileMeta == nil {
		http.Error(w, "File not found", http.StatusNotFound)
		return
	}

	// Check lock
	if h.SM.IsLocked(fileName) && !h.SM.IsLockedBy(fileName, h.NodeID) {
		http.Error(w, "File is locked by another node", http.StatusConflict)
		return
	}

	// Delete chunks locally
	for _, chunkID := range fileMeta.ChunkIDs {
		_ = h.Store.DeleteChunk(chunkID)
	}

	// Propose delete to Raft
	cmd, err := statemachine.BuildCommand(statemachine.CmdDeleteFile, statemachine.DeleteFilePayload{FileName: fileName})
	if err != nil {
		http.Error(w, "Failed to build command: "+err.Error(), http.StatusInternalServerError)
		return
	}

	_, _, err = h.Raft.Propose(cmd)
	if err != nil {
		http.Error(w, "Failed to propose: "+err.Error(), http.StatusInternalServerError)
		return
	}

	time.Sleep(300 * time.Millisecond)

	h.Metrics.Inc("deletes")
	json.NewEncoder(w).Encode(map[string]string{"status": "deleted", "fileName": fileName})
}

func (h *Handler) handleListFiles(w http.ResponseWriter, r *http.Request) {
	files := h.SM.GetAllFiles()
	result := make([]map[string]interface{}, 0, len(files))
	for _, f := range files {
		result = append(result, map[string]interface{}{
			"fileName": f.FileName,
			"size":     f.Size,
			"chunks":   len(f.ChunkIDs),
		})
	}
	json.NewEncoder(w).Encode(map[string]interface{}{"files": result})
}

func (h *Handler) handleLock(w http.ResponseWriter, r *http.Request) {
	vars := mux.Vars(r)
	fileName := vars["filename"]

	// Check if already locked
	if h.SM.IsLocked(fileName) {
		lockInfo := h.SM.GetLock(fileName)
		http.Error(w, fmt.Sprintf("File already locked by node %d", lockInfo.Owner), http.StatusConflict)
		return
	}

	// Use Ricart-Agrawala to acquire distributed lock
	if err := h.LockCoord.RequestLock(fileName); err != nil {
		http.Error(w, "Failed to acquire lock: "+err.Error(), http.StatusInternalServerError)
		return
	}

	// Record in Raft
	if h.Raft.IsLeader() {
		cmd, err := statemachine.BuildCommand(statemachine.CmdLockFile, statemachine.LockFilePayload{
			FileName:  fileName,
			NodeID:    h.NodeID,
			Timestamp: time.Now().UnixNano(),
		})
		if err == nil {
			h.Raft.Propose(cmd)
			time.Sleep(300 * time.Millisecond)
		}
	}

	h.Metrics.Inc("locks_acquired")
	json.NewEncoder(w).Encode(map[string]string{"status": "locked", "fileName": fileName})
}

func (h *Handler) handleUnlock(w http.ResponseWriter, r *http.Request) {
	vars := mux.Vars(r)
	fileName := vars["filename"]

	if !h.LockCoord.IsHolding(fileName) {
		http.Error(w, "Not holding lock for this file", http.StatusBadRequest)
		return
	}

	h.LockCoord.ReleaseLock(fileName)

	// Record in Raft
	if h.Raft.IsLeader() {
		cmd, err := statemachine.BuildCommand(statemachine.CmdUnlockFile, statemachine.LockFilePayload{
			FileName: fileName,
			NodeID:   h.NodeID,
		})
		if err == nil {
			h.Raft.Propose(cmd)
			time.Sleep(300 * time.Millisecond)
		}
	}

	h.Metrics.Inc("locks_released")
	json.NewEncoder(w).Encode(map[string]string{"status": "unlocked", "fileName": fileName})
}

// ---- Raft Internal RPCs ----

func (h *Handler) handleRaftRequestVote(w http.ResponseWriter, r *http.Request) {
	var args raft.RequestVoteArgs
	if err := json.NewDecoder(r.Body).Decode(&args); err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	reply := h.Raft.HandleRequestVote(args)
	json.NewEncoder(w).Encode(reply)
}

func (h *Handler) handleRaftAppendEntries(w http.ResponseWriter, r *http.Request) {
	var args raft.AppendEntriesArgs
	if err := json.NewDecoder(r.Body).Decode(&args); err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	reply := h.Raft.HandleAppendEntries(args)
	json.NewEncoder(w).Encode(reply)
}

// ---- 2PC Internal RPCs ----

func (h *Handler) handleTxnPrepare(w http.ResponseWriter, r *http.Request) {
	var req transaction.PrepareRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}

	// Write to temp storage
	err := h.Store.StoreChunkTemp(req.TxnID, req.ChunkID, req.Data)
	vote := err == nil

	reply := transaction.PrepareReply{
		TxnID:    req.TxnID,
		ChunkID:  req.ChunkID,
		Vote:     vote,
		NodeAddr: h.Addr,
	}
	json.NewEncoder(w).Encode(reply)
}

func (h *Handler) handleTxnCommit(w http.ResponseWriter, r *http.Request) {
	var req transaction.CommitRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}

	if req.Commit {
		if err := h.Store.CommitChunk(req.TxnID, req.ChunkID); err != nil {
			log.Printf("[API] Failed to commit chunk: %v", err)
		}
	} else {
		if err := h.Store.RollbackChunk(req.TxnID, req.ChunkID); err != nil {
			log.Printf("[API] Failed to rollback chunk: %v", err)
		}
	}

	json.NewEncoder(w).Encode(map[string]string{"status": "ok"})
}

// ---- Lock Internal RPCs ----

func (h *Handler) handleLockRequest(w http.ResponseWriter, r *http.Request) {
	var req lock.LockRequest
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	reply := h.LockCoord.HandleLockRequest(req)
	json.NewEncoder(w).Encode(reply)
}

func (h *Handler) handleLockReply(w http.ResponseWriter, r *http.Request) {
	var msg struct {
		Reply        lock.LockReply `json:"reply"`
		FileName     string         `json:"fileName"`
		TargetNodeID int            `json:"targetNodeId"`
	}
	if err := json.NewDecoder(r.Body).Decode(&msg); err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}

	// Only process if this reply is meant for us
	if msg.TargetNodeID == h.NodeID {
		h.LockCoord.HandleLockReply(msg.Reply, msg.FileName)
	}

	json.NewEncoder(w).Encode(map[string]string{"status": "ok"})
}

// ---- Monitoring Endpoints ----

func (h *Handler) handleStatus(w http.ResponseWriter, r *http.Request) {
	status := monitor.NodeStatus{
		NodeID:     h.NodeID,
		Role:       h.Raft.GetRole().String(),
		Term:       h.Raft.GetTerm(),
		LeaderID:   h.Raft.GetLeaderID(),
		PeerCount:  len(h.Peers),
		FilesCount: len(h.SM.ListFiles()),
		LocksCount: len(h.SM.GetAllLocks()),
		Metrics:    h.Metrics.Snapshot(),
	}
	w.Header().Set("Content-Type", "application/json")
	json.NewEncoder(w).Encode(status)
}

func (h *Handler) handleMetrics(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "application/json")
	w.Write(h.Metrics.ToJSON())
}

// ---- Helpers ----

func (h *Handler) redirectToLeader(w http.ResponseWriter, r *http.Request) {
	leaderID := h.Raft.GetLeaderID()
	if leaderID < 0 {
		http.Error(w, "No leader elected yet", http.StatusServiceUnavailable)
		return
	}
	http.Error(w, fmt.Sprintf("Not leader. Current leader is node %d. Redirect your request to the leader.", leaderID), http.StatusTemporaryRedirect)
}

func (h *Handler) selectReplicas() []string {
	// Select up to (replicationFactor - 1) peers as replicas
	maxReplicas := h.ReplFactor - 1
	if maxReplicas > len(h.Peers) {
		maxReplicas = len(h.Peers)
	}
	return h.Peers[:maxReplicas]
}

func (h *Handler) fetchChunkFromReplica(chunkID string, locations []string) ([]byte, error) {
	for _, loc := range locations {
		if loc == h.Addr {
			continue
		}
		// Clean the location — remove leading colon if it's a port-only addr
		addr := loc
		if strings.HasPrefix(addr, ":") {
			addr = "localhost" + addr
		}
		url := fmt.Sprintf("http://%s/chunk/%s", addr, chunkID)
		client := &http.Client{Timeout: 3 * time.Second}
		resp, err := client.Get(url)
		if err != nil {
			continue
		}
		defer resp.Body.Close()
		if resp.StatusCode == 200 {
			return io.ReadAll(resp.Body)
		}
	}
	return nil, fmt.Errorf("chunk %s not found on any replica", chunkID)
}
