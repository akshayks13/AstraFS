package api

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"net/http"
	"net/http/httputil"
	"net/url"
	"sort"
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
	Addr       string // this node's advertised address (host:port)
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

// jsonResponse is a helper for consistent JSON responses.
type jsonResponse struct {
	Success bool        `json:"success"`
	Data    interface{} `json:"data,omitempty"`
	Error   string      `json:"error,omitempty"`
}

func writeJSON(w http.ResponseWriter, status int, resp jsonResponse) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	enc := json.NewEncoder(w)
	enc.SetIndent("", "  ")
	enc.Encode(resp)
}

func writeSuccess(w http.ResponseWriter, data interface{}) {
	writeJSON(w, http.StatusOK, jsonResponse{Success: true, Data: data})
}

func writeError(w http.ResponseWriter, status int, msg string) {
	writeJSON(w, status, jsonResponse{Success: false, Error: msg})
}

// wantsText checks if the client prefers plain text output (curl default).
func wantsText(r *http.Request) bool {
	accept := r.Header.Get("Accept")
	return strings.Contains(accept, "text/plain") || r.URL.Query().Get("format") == "text"
}

// NewRouter creates a mux.Router with all endpoints registered.
func (h *Handler) NewRouter() *mux.Router {
	r := mux.NewRouter()

	// Client endpoints
	r.HandleFunc("/upload", h.handleUpload).Methods("POST")
	r.HandleFunc("/download/{filename}", h.handleDownload).Methods("GET")
	r.HandleFunc("/delete/{filename}", h.handleDelete).Methods("DELETE", "POST")
	r.HandleFunc("/files", h.handleListFiles).Methods("GET")
	r.HandleFunc("/file/{filename}", h.handleFileView).Methods("GET")
	r.HandleFunc("/file/{filename}", h.handleFileEdit).Methods("PUT")
	r.HandleFunc("/file/{filename}/info", h.handleFileInfo).Methods("GET")
	r.HandleFunc("/lock/{filename}", h.handleLock).Methods("POST")
	r.HandleFunc("/unlock/{filename}", h.handleUnlock).Methods("POST")

	// Chunk serving (for cross-node chunk fetching)
	r.HandleFunc("/chunk/{chunkID}", h.handleChunkGet).Methods("GET")
	r.HandleFunc("/chunks", h.handleChunksList).Methods("GET")

	// Raft internal RPCs
	r.HandleFunc("/raft/requestVote", h.handleRaftRequestVote).Methods("POST")
	r.HandleFunc("/raft/appendEntries", h.handleRaftAppendEntries).Methods("POST")

	// Replication internal RPCs
	r.HandleFunc("/transaction/prepare", h.handleTxnPrepare).Methods("POST")
	r.HandleFunc("/transaction/commit", h.handleTxnCommit).Methods("POST")

	// Lock internal RPCs (use /internal/ prefix to avoid conflict with /lock/{filename})
	r.HandleFunc("/internal/lock/request", h.handleLockRequest).Methods("POST")
	r.HandleFunc("/internal/lock/reply", h.handleLockReply).Methods("POST")
	r.HandleFunc("/internal/lock/abort", h.handleLockAbort).Methods("POST")

	// Raft and Deadlock internal forwards
	r.HandleFunc("/internal/raft/propose", h.handleRaftPropose).Methods("POST")
	r.HandleFunc("/internal/deadlock/edge", h.handleDeadlockEdge).Methods("POST")
	r.HandleFunc("/internal/deadlock/remove", h.handleDeadlockRemoveEdge).Methods("POST")

	// Monitoring
	r.HandleFunc("/status", h.handleStatus).Methods("GET")
	r.HandleFunc("/metrics", h.handleMetrics).Methods("GET")
	r.HandleFunc("/health", h.handleHealth).Methods("GET")
	r.HandleFunc("/metadata", h.handleMetadata).Methods("GET")
	r.HandleFunc("/raft/log", h.handleRaftLog).Methods("GET")

	// Middleware to count requests
	r.Use(func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			h.Metrics.Inc("requests")
			next.ServeHTTP(w, r)
		})
	})

	return r
}

// ---- Leader Proxy ----

// forwardToLeader proxies the request to the current Raft leader.
// Returns true if the request was forwarded, false if this node should handle it.
func (h *Handler) forwardToLeader(w http.ResponseWriter, r *http.Request) bool {
	if h.Raft.IsLeader() {
		return false // we are the leader, handle locally
	}

	leaderAddr := h.Raft.GetLeaderAddr()
	if leaderAddr == "" {
		writeError(w, http.StatusServiceUnavailable, "No leader elected yet. Please retry shortly.")
		return true
	}

	// Reverse-proxy the request to the leader
	target, err := url.Parse("http://" + leaderAddr)
	if err != nil {
		writeError(w, http.StatusInternalServerError, "Failed to resolve leader address")
		return true
	}

	proxy := httputil.NewSingleHostReverseProxy(target)
	proxy.ErrorHandler = func(rw http.ResponseWriter, req *http.Request, err error) {
		writeError(rw, http.StatusBadGateway, fmt.Sprintf("Failed to reach leader at %s: %v", leaderAddr, err))
	}

	log.Printf("[API] Forwarding %s %s to leader at %s", r.Method, r.URL.Path, leaderAddr)
	proxy.ServeHTTP(w, r)
	return true
}

// ---- Client Endpoints ----

func (h *Handler) handleUpload(w http.ResponseWriter, r *http.Request) {
	if h.forwardToLeader(w, r) {
		return
	}

	// Parse multipart form
	if err := r.ParseMultipartForm(64 << 20); err != nil { // 64MB max
		writeError(w, http.StatusBadRequest, "Failed to parse form: "+err.Error())
		return
	}

	file, header, err := r.FormFile("file")
	if err != nil {
		writeError(w, http.StatusBadRequest, "Missing 'file' field: "+err.Error())
		return
	}
	defer file.Close()

	fileName := header.Filename
	log.Printf("[API] Upload request for: %s (%d bytes)", fileName, header.Size)

	// Check if file is locked
	if h.SM.IsLocked(fileName) {
		writeError(w, http.StatusConflict, "File is locked by another client/node")
		return
	}

	// Read file data
	fileData, err := io.ReadAll(file)
	if err != nil {
		writeError(w, http.StatusInternalServerError, "Failed to read file: "+err.Error())
		return
	}

	// Clean up old chunks if re-uploading the same file
	existingFile := h.SM.GetFile(fileName)
	if existingFile != nil {
		for _, oldChunkID := range existingFile.ChunkIDs {
			_ = h.Store.DeleteChunk(oldChunkID)
		}
		log.Printf("[API] Cleaned up %d old chunks for re-upload of %s", len(existingFile.ChunkIDs), fileName)
	}

	// Split into chunks
	chunks, err := h.Store.SplitFile(fileName, bytes.NewReader(fileData))
	if err != nil {
		writeError(w, http.StatusInternalServerError, "Failed to split file: "+err.Error())
		return
	}

	// Determine replica targets
	replicas := h.selectReplicas()

	// Store chunks locally first
	for _, chunk := range chunks {
		if err := h.Store.StoreChunkDirect(chunk.ChunkID, chunk.Data); err != nil {
			writeError(w, http.StatusInternalServerError, "Failed to store chunk locally: "+err.Error())
			return
		}
	}

	// Replicate to peers using quorum-based replication
	chunkLocs := make(map[string][]string)
	for _, chunk := range chunks {
		txnID := fmt.Sprintf("txn-%s-%s-%d", fileName, chunk.ChunkID, time.Now().UnixNano())

		// Start with local node (always has the chunk)
		locs := []string{h.Addr}

		if len(replicas) > 0 {
			result := h.TxnCoord.ReplicateChunk(txnID, chunk.ChunkID, chunk.Data, replicas)
			if result.Error != nil {
				log.Printf("[API] Warning: quorum not reached for chunk %s: %v", chunk.ChunkID, result.Error)
				// Continue — at least we have local copy
			}
			// Only add nodes that actually stored the chunk
			locs = append(locs, result.SuccessNodes...)
		}

		chunkLocs[chunk.ChunkID] = locs
	}

	// Build file metadata
	chunkIDs := make([]string, len(chunks))
	for i, c := range chunks {
		chunkIDs[i] = c.ChunkID
	}

	now := time.Now().Unix()
	// Check if file already exists (update vs create)
	existingMeta := h.SM.GetFile(fileName)
	createdAt := now
	if existingMeta != nil && existingMeta.CreatedAt > 0 {
		createdAt = existingMeta.CreatedAt
	}

	fileMeta := statemachine.FileMeta{
		FileName:  fileName,
		ChunkIDs:  chunkIDs,
		ChunkLocs: chunkLocs,
		Size:      int64(len(fileData)),
		CreatedAt: createdAt,
		UpdatedAt: now,
	}

	// Propose to Raft
	cmd, err := statemachine.BuildCommand(statemachine.CmdPutFile, statemachine.PutFilePayload{FileMeta: fileMeta})
	if err != nil {
		writeError(w, http.StatusInternalServerError, "Failed to build command: "+err.Error())
		return
	}

	_, _, err = h.Raft.Propose(cmd)
	if err != nil {
		// Leadership may have changed during upload — forward to new leader
		log.Printf("[API] Lost leadership during upload, forwarding proposal to new leader")
		h.proposeCommand(cmd)
	}

	// Wait briefly for commit
	time.Sleep(500 * time.Millisecond)

	isUpdate := existingFile != nil
	action := "uploaded"
	if isUpdate {
		action = "updated"
	}

	h.Metrics.Inc("uploads")

	// Build chunk detail list for response
	chunkDetail := make([]map[string]interface{}, len(chunks))
	for i, c := range chunks {
		chunkDetail[i] = map[string]interface{}{
			"index":     i,
			"chunkId":   c.ChunkID,
			"size":      len(c.Data),
			"locations": chunkLocs[c.ChunkID],
		}
	}

	writeSuccess(w, map[string]interface{}{
		"fileName":   fileName,
		"action":     action,
		"size":       len(fileData),
		"chunkSize":  h.Store.ChunkSize,
		"chunkCount": len(chunks),
		"chunks":     chunkDetail,
		"replicas":   len(replicas) + 1,
	})
}

func (h *Handler) handleDownload(w http.ResponseWriter, r *http.Request) {
	vars := mux.Vars(r)
	fileName := vars["filename"]

	fileMeta := h.SM.GetFile(fileName)
	if fileMeta == nil {
		writeError(w, http.StatusNotFound, fmt.Sprintf("File '%s' not found", fileName))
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
				writeError(w, http.StatusInternalServerError, fmt.Sprintf("Failed to get chunk %s: %v", chunkID, err))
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
	if h.forwardToLeader(w, r) {
		return
	}

	vars := mux.Vars(r)
	fileName := vars["filename"]

	fileMeta := h.SM.GetFile(fileName)
	if fileMeta == nil {
		writeError(w, http.StatusNotFound, fmt.Sprintf("File '%s' not found", fileName))
		return
	}

	// Check if file is locked
	if h.SM.IsLocked(fileName) {
		writeError(w, http.StatusConflict, "File is locked by another client/node")
		return
	}

	// Delete chunks locally
	for _, chunkID := range fileMeta.ChunkIDs {
		_ = h.Store.DeleteChunk(chunkID)
	}

	// Propose delete to Raft
	cmd, err := statemachine.BuildCommand(statemachine.CmdDeleteFile, statemachine.DeleteFilePayload{FileName: fileName})
	if err != nil {
		writeError(w, http.StatusInternalServerError, "Failed to build command: "+err.Error())
		return
	}

	_, _, err = h.Raft.Propose(cmd)
	if err != nil {
		writeError(w, http.StatusInternalServerError, "Failed to propose: "+err.Error())
		return
	}

	time.Sleep(300 * time.Millisecond)

	h.Metrics.Inc("deletes")
	writeSuccess(w, map[string]string{"fileName": fileName, "status": "deleted"})
}

func (h *Handler) handleListFiles(w http.ResponseWriter, r *http.Request) {
	files := h.SM.GetAllFiles()

	// Sort files by name for consistent output
	fileList := make([]*statemachine.FileMeta, 0, len(files))
	for _, f := range files {
		fileList = append(fileList, f)
	}
	sort.Slice(fileList, func(i, j int) bool {
		return fileList[i].FileName < fileList[j].FileName
	})

	if wantsText(r) {
		w.Header().Set("Content-Type", "text/plain")
		if len(fileList) == 0 {
			fmt.Fprintf(w, "\n  No files stored in the cluster.\n\n")
			fmt.Fprintf(w, "  Upload one with: curl -X POST -F 'file=@myfile.txt' http://%s/upload\n\n", h.Addr)
			return
		}
		fmt.Fprintf(w, "\n  ╔══════════════════════════════════════════════════════════════════╗\n")
		fmt.Fprintf(w, "  ║  AstraFS — Files (%d total)                                     ║\n", len(fileList))
		fmt.Fprintf(w, "  ╚══════════════════════════════════════════════════════════════════╝\n\n")
		fmt.Fprintf(w, "  %-4s  %-25s  %10s  %6s  %6s  %-20s\n", "#", "FILE NAME", "SIZE", "CHUNKS", "LOCKED", "UPDATED")
		fmt.Fprintf(w, "  %-4s  %-25s  %10s  %6s  %6s  %-20s\n", "----", "-------------------------", "----------", "------", "------", "--------------------")
		for i, f := range fileList {
			sizeStr := formatSize(f.Size)
			lockStr := "   ✗"
			if h.SM.IsLocked(f.FileName) {
				lockStr = "   ✓"
			}
			updatedStr := "-"
			if f.UpdatedAt > 0 {
				updatedStr = time.Unix(f.UpdatedAt, 0).Format("2006-01-02 15:04:05")
			}
			fmt.Fprintf(w, "  %-4d  %-25s  %10s  %6d  %6s  %-20s\n", i+1, truncate(f.FileName, 25), sizeStr, len(f.ChunkIDs), lockStr, updatedStr)
		}
		fmt.Fprintf(w, "\n")
		return
	}

	result := make([]map[string]interface{}, 0, len(fileList))
	for _, f := range fileList {
		entry := map[string]interface{}{
			"fileName": f.FileName,
			"size":     f.Size,
			"chunks":   len(f.ChunkIDs),
			"locked":   h.SM.IsLocked(f.FileName),
		}
		if f.CreatedAt > 0 {
			entry["createdAt"] = time.Unix(f.CreatedAt, 0).Format(time.RFC3339)
		}
		if f.UpdatedAt > 0 {
			entry["updatedAt"] = time.Unix(f.UpdatedAt, 0).Format(time.RFC3339)
		}
		result = append(result, entry)
	}
	writeSuccess(w, map[string]interface{}{
		"files": result,
		"count": len(result),
	})
}

func (h *Handler) handleFileView(w http.ResponseWriter, r *http.Request) {
	vars := mux.Vars(r)
	fileName := vars["filename"]

	fileMeta := h.SM.GetFile(fileName)
	if fileMeta == nil {
		writeError(w, http.StatusNotFound, fmt.Sprintf("File '%s' not found", fileName))
		return
	}

	// Reassemble chunks
	var buf bytes.Buffer
	for _, chunkID := range fileMeta.ChunkIDs {
		data, err := h.Store.GetChunk(chunkID)
		if err != nil {
			data, err = h.fetchChunkFromReplica(chunkID, fileMeta.ChunkLocs[chunkID])
			if err != nil {
				writeError(w, http.StatusInternalServerError, fmt.Sprintf("Failed to get chunk %s: %v", chunkID, err))
				return
			}
		}
		buf.Write(data)
	}

	// Return file content
	if wantsText(r) {
		w.Header().Set("Content-Type", "text/plain")
		w.Write(buf.Bytes())
		return
	}

	writeSuccess(w, map[string]interface{}{
		"fileName": fileName,
		"size":     fileMeta.Size,
		"content":  buf.String(),
	})
}

func (h *Handler) handleFileEdit(w http.ResponseWriter, r *http.Request) {
	if h.forwardToLeader(w, r) {
		return
	}

	vars := mux.Vars(r)
	fileName := vars["filename"]

	// Check if file exists
	existingMeta := h.SM.GetFile(fileName)
	if existingMeta == nil {
		writeError(w, http.StatusNotFound, fmt.Sprintf("File '%s' not found. Use POST /upload to create new files.", fileName))
		return
	}

	// Check if file is locked
	if h.SM.IsLocked(fileName) {
		writeError(w, http.StatusConflict, "File is locked by another client/node")
		return
	}

	// Read new content from request body
	newContent, err := io.ReadAll(r.Body)
	if err != nil {
		writeError(w, http.StatusBadRequest, "Failed to read request body: "+err.Error())
		return
	}

	if len(newContent) == 0 {
		writeError(w, http.StatusBadRequest, "Request body is empty. Send the new file content in the body.")
		return
	}

	// Delete old chunks
	for _, chunkID := range existingMeta.ChunkIDs {
		_ = h.Store.DeleteChunk(chunkID)
	}

	// Split new content into chunks
	chunks, err := h.Store.SplitFile(fileName, bytes.NewReader(newContent))
	if err != nil {
		writeError(w, http.StatusInternalServerError, "Failed to split file: "+err.Error())
		return
	}

	// Store locally
	for _, chunk := range chunks {
		if err := h.Store.StoreChunkDirect(chunk.ChunkID, chunk.Data); err != nil {
			writeError(w, http.StatusInternalServerError, "Failed to store chunk: "+err.Error())
			return
		}
	}

	// Replicate using quorum-based replication
	replicas := h.selectReplicas()
	chunkLocs := make(map[string][]string)
	for _, chunk := range chunks {
		txnID := fmt.Sprintf("txn-%s-%s-%d", fileName, chunk.ChunkID, time.Now().UnixNano())

		// Start with local node (always has the chunk)
		locs := []string{h.Addr}

		if len(replicas) > 0 {
			result := h.TxnCoord.ReplicateChunk(txnID, chunk.ChunkID, chunk.Data, replicas)
			if result.Error != nil {
				log.Printf("[API] Warning: quorum not reached for chunk %s: %v", chunk.ChunkID, result.Error)
			}
			// Only add nodes that actually stored the chunk
			locs = append(locs, result.SuccessNodes...)
		}

		chunkLocs[chunk.ChunkID] = locs
	}

	chunkIDs := make([]string, len(chunks))
	for i, c := range chunks {
		chunkIDs[i] = c.ChunkID
	}

	fileMeta := statemachine.FileMeta{
		FileName:  fileName,
		ChunkIDs:  chunkIDs,
		ChunkLocs: chunkLocs,
		Size:      int64(len(newContent)),
		CreatedAt: existingMeta.CreatedAt,
		UpdatedAt: time.Now().Unix(),
	}

	cmd, err := statemachine.BuildCommand(statemachine.CmdPutFile, statemachine.PutFilePayload{FileMeta: fileMeta})
	if err != nil {
		writeError(w, http.StatusInternalServerError, "Failed to build command: "+err.Error())
		return
	}

	_, _, err = h.Raft.Propose(cmd)
	if err != nil {
		writeError(w, http.StatusInternalServerError, "Failed to propose: "+err.Error())
		return
	}

	time.Sleep(500 * time.Millisecond)

	h.Metrics.Inc("uploads")
	writeSuccess(w, map[string]interface{}{
		"fileName": fileName,
		"size":     len(newContent),
		"chunks":   len(chunks),
		"status":   "updated",
	})
}

func (h *Handler) handleFileInfo(w http.ResponseWriter, r *http.Request) {
	vars := mux.Vars(r)
	fileName := vars["filename"]

	fileMeta := h.SM.GetFile(fileName)
	if fileMeta == nil {
		writeError(w, http.StatusNotFound, fmt.Sprintf("File '%s' not found", fileName))
		return
	}

	lockInfo := h.SM.GetLock(fileName)

	if wantsText(r) {
		w.Header().Set("Content-Type", "text/plain")
		fmt.Fprintf(w, "\n  ╔══════════════════════════════════════════╗\n")
		fmt.Fprintf(w, "  ║  File Info                               ║\n")
		fmt.Fprintf(w, "  ╚══════════════════════════════════════════╝\n\n")
		fmt.Fprintf(w, "  Name:       %s\n", fileMeta.FileName)
		fmt.Fprintf(w, "  Size:       %s (%d bytes)\n", formatSize(fileMeta.Size), fileMeta.Size)
		fmt.Fprintf(w, "  Chunks:     %d\n", len(fileMeta.ChunkIDs))
		if lockInfo != nil {
			fmt.Fprintf(w, "  Locked:     ✓ (by node %d)\n", lockInfo.Owner)
		} else {
			fmt.Fprintf(w, "  Locked:     ✗\n")
		}
		if fileMeta.CreatedAt > 0 {
			fmt.Fprintf(w, "  Created:    %s\n", time.Unix(fileMeta.CreatedAt, 0).Format("2006-01-02 15:04:05"))
		}
		if fileMeta.UpdatedAt > 0 {
			fmt.Fprintf(w, "  Updated:    %s\n", time.Unix(fileMeta.UpdatedAt, 0).Format("2006-01-02 15:04:05"))
		}
		fmt.Fprintf(w, "\n  ── Chunks ──\n")
		fmt.Fprintf(w, "  %-6s  %-18s  %10s  %s\n", "INDEX", "CHUNK ID", "SIZE", "LOCATIONS")
		fmt.Fprintf(w, "  %-6s  %-18s  %10s  %s\n", "------", "------------------", "----------", "----------------------------")
		for i, cid := range fileMeta.ChunkIDs {
			locs := fileMeta.ChunkLocs[cid]
			chunkSize, _ := h.Store.GetChunkSize(cid)
			fmt.Fprintf(w, "  %-6d  %-18s  %10s  %s\n", i, truncate(cid, 18), formatSize(chunkSize), strings.Join(locs, ", "))
		}
		fmt.Fprintf(w, "\n")
		return
	}

	var lockData interface{}
	if lockInfo != nil {
		lockData = map[string]interface{}{
			"locked": true,
			"owner":  lockInfo.Owner,
		}
	} else {
		lockData = map[string]interface{}{
			"locked": false,
		}
	}

	chunkDetails := make([]map[string]interface{}, len(fileMeta.ChunkIDs))
	for i, cid := range fileMeta.ChunkIDs {
		chunkDetails[i] = map[string]interface{}{
			"chunkId":   cid,
			"index":     i,
			"locations": fileMeta.ChunkLocs[cid],
		}
	}

	info := map[string]interface{}{
		"fileName": fileMeta.FileName,
		"size":     fileMeta.Size,
		"chunks":   chunkDetails,
		"lock":     lockData,
	}
	if fileMeta.CreatedAt > 0 {
		info["createdAt"] = time.Unix(fileMeta.CreatedAt, 0).Format(time.RFC3339)
	}
	if fileMeta.UpdatedAt > 0 {
		info["updatedAt"] = time.Unix(fileMeta.UpdatedAt, 0).Format(time.RFC3339)
	}

	writeSuccess(w, info)
}

func (h *Handler) handleLock(w http.ResponseWriter, r *http.Request) {
	vars := mux.Vars(r)
	fileName := vars["filename"]

	// Check if file exists
	if h.SM.GetFile(fileName) == nil {
		writeError(w, http.StatusNotFound, fmt.Sprintf("File '%s' not found", fileName))
		return
	}

	// Use Ricart-Agrawala to acquire distributed lock
	if err := h.LockCoord.RequestLock(fileName); err != nil {
		writeError(w, http.StatusInternalServerError, "Failed to acquire lock: "+err.Error())
		return
	}

	// Record in Raft
	cmd, err := statemachine.BuildCommand(statemachine.CmdLockFile, statemachine.LockFilePayload{
		FileName:  fileName,
		NodeID:    h.NodeID,
		Timestamp: time.Now().UnixNano(),
	})
	if err == nil {
		h.proposeCommand(cmd)
	}

	h.Metrics.Inc("locks_acquired")
	writeSuccess(w, map[string]string{"fileName": fileName, "status": "locked"})
}

func (h *Handler) handleUnlock(w http.ResponseWriter, r *http.Request) {
	vars := mux.Vars(r)
	fileName := vars["filename"]

	if !h.LockCoord.IsHolding(fileName) {
		// Check if another node holds it
		if h.SM.IsLocked(fileName) {
			lockInfo := h.SM.GetLock(fileName)
			writeError(w, http.StatusConflict, fmt.Sprintf("File is locked by node %d — unlock from that node", lockInfo.Owner))
		} else {
			writeError(w, http.StatusBadRequest, "File is not locked")
		}
		return
	}

	h.LockCoord.ReleaseLock(fileName)

	// Record in Raft
	cmd, err := statemachine.BuildCommand(statemachine.CmdUnlockFile, statemachine.LockFilePayload{
		FileName: fileName,
		NodeID:   h.NodeID,
	})
	if err == nil {
		h.proposeCommand(cmd)
	}

	h.Metrics.Inc("locks_released")
	writeSuccess(w, map[string]string{"fileName": fileName, "status": "unlocked"})
}

// proposeCommand proposes a command to Raft. If not leader, it forwards to the leader.
func (h *Handler) proposeCommand(cmd []byte) {
	if h.Raft.IsLeader() {
		h.Raft.Propose(cmd)
		time.Sleep(300 * time.Millisecond)
		return
	}

	leader := h.Raft.GetLeaderAddr()
	if leader == "" {
		log.Printf("[API] Cannot propose command — no leader known")
		return
	}

	log.Printf("[API] Forwarding command proposal to leader %s", leader)
	client := &http.Client{Timeout: 3 * time.Second}
	url := fmt.Sprintf("http://%s/internal/raft/propose", leader)
	resp, err := client.Post(url, "application/octet-stream", bytes.NewReader(cmd))
	if err != nil {
		log.Printf("[API] Failed to forward proposal: %v", err)
		return
	}
	resp.Body.Close()
	time.Sleep(300 * time.Millisecond)
}

// handleRaftPropose allows followers to push state machine commands to the Leader
func (h *Handler) handleRaftPropose(w http.ResponseWriter, r *http.Request) {
	if !h.Raft.IsLeader() {
		writeError(w, http.StatusBadGateway, "I am not the leader")
		return
	}
	cmdData, err := io.ReadAll(r.Body)
	if err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	h.Raft.Propose(cmdData)
	writeSuccess(w, map[string]string{"status": "proposed"})
}

// ---- Deadlock Edge Forwarding ----

func (h *Handler) handleDeadlockEdge(w http.ResponseWriter, r *http.Request) {
	if !h.Raft.IsLeader() {
		writeError(w, http.StatusBadGateway, "I am not the leader")
		return
	}
	var req struct {
		Waiter int `json:"waiter"`
		Holder int `json:"holder"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err == nil {
		h.Deadlock.AddEdge(req.Waiter, req.Holder)
	}
	writeSuccess(w, map[string]string{"status": "recorded"})
}

func (h *Handler) handleDeadlockRemoveEdge(w http.ResponseWriter, r *http.Request) {
	if !h.Raft.IsLeader() {
		writeError(w, http.StatusBadGateway, "I am not the leader")
		return
	}
	var req struct {
		Waiter int `json:"waiter"`
		Holder int `json:"holder"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err == nil {
		h.Deadlock.RemoveEdge(req.Waiter, req.Holder)
	}
	writeSuccess(w, map[string]string{"status": "removed"})
}

// ---- Chunk Serving ----

func (h *Handler) handleChunkGet(w http.ResponseWriter, r *http.Request) {
	vars := mux.Vars(r)
	chunkID := vars["chunkID"]

	data, err := h.Store.GetChunk(chunkID)
	if err != nil {
		writeError(w, http.StatusNotFound, fmt.Sprintf("Chunk '%s' not found on this node", chunkID))
		return
	}

	w.Header().Set("Content-Type", "application/octet-stream")
	w.Header().Set("Content-Length", fmt.Sprintf("%d", len(data)))
	w.Write(data)
}

func (h *Handler) handleChunksList(w http.ResponseWriter, r *http.Request) {
	chunks, err := h.Store.ListChunks()
	if err != nil {
		writeError(w, http.StatusInternalServerError, "Failed to list chunks: "+err.Error())
		return
	}

	// Build a reverse map: chunkID -> fileName for context
	allFiles := h.SM.GetAllFiles()
	chunkToFile := make(map[string]string)
	chunkToLocs := make(map[string][]string)
	for _, f := range allFiles {
		for _, cid := range f.ChunkIDs {
			chunkToFile[cid] = f.FileName
			chunkToLocs[cid] = f.ChunkLocs[cid]
		}
	}

	if wantsText(r) {
		w.Header().Set("Content-Type", "text/plain")
		fmt.Fprintf(w, "\n  ╔══════════════════════════════════════════════════════════════════════════╗\n")
		fmt.Fprintf(w, "  ║  Chunks on Node %d (%d chunks)                                         ║\n", h.NodeID, len(chunks))
		fmt.Fprintf(w, "  ╚══════════════════════════════════════════════════════════════════════════╝\n\n")

		if len(chunks) == 0 {
			fmt.Fprintf(w, "  No chunks stored on this node.\n\n")
			return
		}

		fmt.Fprintf(w, "  %-4s  %-18s  %10s  %-20s  %-30s\n", "#", "CHUNK ID", "SIZE", "BELONGS TO", "REPLICATED ON")
		fmt.Fprintf(w, "  %-4s  %-18s  %10s  %-20s  %-30s\n", "----", "------------------", "----------", "--------------------", "------------------------------")
		for i, c := range chunks {
			fileName := chunkToFile[c.ChunkID]
			if fileName == "" {
				fileName = "(orphaned)"
			}
			locs := chunkToLocs[c.ChunkID]
			locsStr := "-"
			if len(locs) > 0 {
				locsStr = strings.Join(locs, ", ")
			}
			fmt.Fprintf(w, "  %-4d  %-18s  %10s  %-20s  %-30s\n", i+1, truncate(c.ChunkID, 18), formatSize(c.Size), truncate(fileName, 20), truncate(locsStr, 30))
		}

		// Summary
		var totalSize int64
		for _, c := range chunks {
			totalSize += c.Size
		}
		fmt.Fprintf(w, "\n  Total: %d chunks, %s\n\n", len(chunks), formatSize(totalSize))
		return
	}

	// JSON response with file association
	result := make([]map[string]interface{}, len(chunks))
	for i, c := range chunks {
		entry := map[string]interface{}{
			"chunkId": c.ChunkID,
			"size":    c.Size,
		}
		if fn, ok := chunkToFile[c.ChunkID]; ok {
			entry["fileName"] = fn
			entry["locations"] = chunkToLocs[c.ChunkID]
		} else {
			entry["fileName"] = nil
			entry["orphaned"] = true
		}
		result[i] = entry
	}

	var totalSize int64
	for _, c := range chunks {
		totalSize += c.Size
	}

	writeSuccess(w, map[string]interface{}{
		"nodeId":    h.NodeID,
		"chunks":    result,
		"count":     len(chunks),
		"totalSize": totalSize,
	})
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

// ---- Replication Internal RPCs ----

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

func (h *Handler) handleLockAbort(w http.ResponseWriter, r *http.Request) {
	var req struct {
		VictimNodeID int `json:"victimNodeId"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err == nil {
		if req.VictimNodeID == h.NodeID {
			h.LockCoord.HandleAbort()
		}
	}
	writeSuccess(w, map[string]string{"status": "aborted"})
}

// ---- Monitoring Endpoints ----

func (h *Handler) handleStatus(w http.ResponseWriter, r *http.Request) {
	leaderAddr := h.Raft.GetLeaderAddr()
	if h.Raft.IsLeader() {
		leaderAddr = h.Addr
	}

	role := h.Raft.GetRole().String()
	term := h.Raft.GetTerm()
	leaderID := h.Raft.GetLeaderID()
	filesCount := len(h.SM.ListFiles())
	locksCount := len(h.SM.GetAllLocks())
	metrics := h.Metrics.Snapshot()

	if wantsText(r) {
		w.Header().Set("Content-Type", "text/plain")
		roleIcon := "👤"
		if role == "leader" {
			roleIcon = "👑"
		} else if role == "candidate" {
			roleIcon = "🗳️"
		}
		fmt.Fprintf(w, "\n  ╔══════════════════════════════════════════╗\n")
		fmt.Fprintf(w, "  ║  AstraFS Node Status                     ║\n")
		fmt.Fprintf(w, "  ╚══════════════════════════════════════════╝\n\n")
		fmt.Fprintf(w, "  Node ID:      %d\n", h.NodeID)
		fmt.Fprintf(w, "  Address:      %s\n", h.Addr)
		fmt.Fprintf(w, "  Role:         %s %s\n", roleIcon, strings.ToUpper(role))
		fmt.Fprintf(w, "  Term:         %d\n", term)
		fmt.Fprintf(w, "  Leader:       node %d (%s)\n", leaderID, leaderAddr)
		fmt.Fprintf(w, "  Peers:        %d  [%s]\n", len(h.Peers), strings.Join(h.Peers, ", "))
		fmt.Fprintf(w, "  Files:        %d\n", filesCount)
		fmt.Fprintf(w, "  Active Locks: %d\n", locksCount)
		fmt.Fprintf(w, "\n  ── Metrics ──\n")
		fmt.Fprintf(w, "  Uptime:       %.0fs\n", metrics["uptimeSeconds"])
		fmt.Fprintf(w, "  Requests:     %v\n", metrics["requestsServed"])
		fmt.Fprintf(w, "  Uploads:      %v\n", metrics["uploadsCompleted"])
		fmt.Fprintf(w, "  Downloads:    %v\n", metrics["downloadsCompleted"])
		fmt.Fprintf(w, "  Deletes:      %v\n", metrics["deletesCompleted"])
		fmt.Fprintf(w, "\n")
		return
	}

	status := map[string]interface{}{
		"nodeId":     h.NodeID,
		"addr":       h.Addr,
		"role":       role,
		"term":       term,
		"leaderId":   leaderID,
		"leaderAddr": leaderAddr,
		"peerCount":  len(h.Peers),
		"peers":      h.Peers,
		"filesCount": filesCount,
		"locksCount": locksCount,
		"metrics":    metrics,
	}
	writeSuccess(w, status)
}

func (h *Handler) handleMetrics(w http.ResponseWriter, r *http.Request) {
	writeSuccess(w, h.Metrics.Snapshot())
}

func (h *Handler) handleHealth(w http.ResponseWriter, r *http.Request) {
	if wantsText(r) {
		w.Header().Set("Content-Type", "text/plain")
		fmt.Fprintf(w, "✓ Node %d is healthy (%s)\n", h.NodeID, h.Raft.GetRole().String())
		return
	}
	writeSuccess(w, map[string]interface{}{
		"status": "healthy",
		"nodeId": h.NodeID,
		"role":   h.Raft.GetRole().String(),
	})
}

func (h *Handler) handleMetadata(w http.ResponseWriter, r *http.Request) {
	files := h.SM.GetAllFiles()
	locks := h.SM.GetAllLocks()

	if wantsText(r) {
		w.Header().Set("Content-Type", "text/plain")
		fmt.Fprintf(w, "\n  ╔══════════════════════════════════════════════════════════════════╗\n")
		fmt.Fprintf(w, "  ║  Replicated Metadata (via Raft)                                  ║\n")
		fmt.Fprintf(w, "  ║  This data is identical on every node in the cluster.            ║\n")
		fmt.Fprintf(w, "  ╚══════════════════════════════════════════════════════════════════╝\n\n")

		// Files section
		fmt.Fprintf(w, "  ── Files (%d) ──\n\n", len(files))
		if len(files) == 0 {
			fmt.Fprintf(w, "  (no files stored)\n\n")
		} else {
			for _, f := range files {
				fmt.Fprintf(w, "  📄 %s\n", f.FileName)
				fmt.Fprintf(w, "     Size:       %s (%d bytes)\n", formatSize(f.Size), f.Size)
				fmt.Fprintf(w, "     Chunks:     %d\n", len(f.ChunkIDs))
				if f.CreatedAt > 0 {
					fmt.Fprintf(w, "     Created:    %s\n", time.Unix(f.CreatedAt, 0).Format("2006-01-02 15:04:05"))
				}
				if f.UpdatedAt > 0 {
					fmt.Fprintf(w, "     Updated:    %s\n", time.Unix(f.UpdatedAt, 0).Format("2006-01-02 15:04:05"))
				}
				for i, cid := range f.ChunkIDs {
					locs := f.ChunkLocs[cid]
					fmt.Fprintf(w, "     Chunk[%d]:   %s → [%s]\n", i, cid, strings.Join(locs, ", "))
				}
				fmt.Fprintf(w, "\n")
			}
		}

		// Locks section
		fmt.Fprintf(w, "  ── Locks (%d) ──\n\n", len(locks))
		if len(locks) == 0 {
			fmt.Fprintf(w, "  (no active locks)\n\n")
		} else {
			for fileName, lock := range locks {
				fmt.Fprintf(w, "  🔒 %s — locked by node %d\n", fileName, lock.Owner)
			}
			fmt.Fprintf(w, "\n")
		}
		return
	}

	// JSON response
	fileList := make([]interface{}, 0, len(files))
	for _, f := range files {
		fileList = append(fileList, f)
	}
	lockList := make(map[string]interface{}, len(locks))
	for k, v := range locks {
		lockList[k] = v
	}
	writeSuccess(w, map[string]interface{}{
		"files":     fileList,
		"fileCount": len(files),
		"locks":     lockList,
		"lockCount": len(locks),
	})
}

func (h *Handler) handleRaftLog(w http.ResponseWriter, r *http.Request) {
	entries := h.Raft.GetLogEntries()
	commitIndex := h.Raft.GetCommitIndex()

	if wantsText(r) {
		w.Header().Set("Content-Type", "text/plain")
		fmt.Fprintf(w, "\n  ╔══════════════════════════════════════════════════════════════════╗\n")
		fmt.Fprintf(w, "  ║  Raft Log (Node %d)                                              ║\n", h.NodeID)
		fmt.Fprintf(w, "  ╚══════════════════════════════════════════════════════════════════╝\n\n")
		fmt.Fprintf(w, "  Role:         %s\n", strings.ToUpper(h.Raft.GetRole().String()))
		fmt.Fprintf(w, "  Term:         %d\n", h.Raft.GetTerm())
		fmt.Fprintf(w, "  Commit Index: %d\n", commitIndex)
		fmt.Fprintf(w, "  Log Length:   %d entries\n\n", len(entries))

		if len(entries) == 0 {
			fmt.Fprintf(w, "  (empty log)\n\n")
			return
		}

		fmt.Fprintf(w, "  %-6s  %-6s  %-10s  %s\n", "INDEX", "TERM", "STATUS", "COMMAND")
		fmt.Fprintf(w, "  %-6s  %-6s  %-10s  %s\n", "------", "------", "----------", strings.Repeat("-", 50))
		for _, entry := range entries {
			status := "pending"
			if entry.Index <= commitIndex {
				status = "committed"
			}
			// Parse command to show human-readable summary
			cmdSummary := parseCommandSummary(entry.Command)
			fmt.Fprintf(w, "  %-6d  %-6d  %-10s  %s\n", entry.Index, entry.Term, status, cmdSummary)
		}
		fmt.Fprintf(w, "\n")
		return
	}

	writeSuccess(w, map[string]interface{}{
		"nodeId":      h.NodeID,
		"role":        h.Raft.GetRole().String(),
		"term":        h.Raft.GetTerm(),
		"commitIndex": commitIndex,
		"logLength":   len(entries),
		"entries":     entries,
	})
}

// ---- Helpers ----

func (h *Handler) selectReplicas() []string {
	// Select up to (replicationFactor - 1) peers as replicas
	maxReplicas := h.ReplFactor - 1
	if maxReplicas > len(h.Peers) {
		maxReplicas = len(h.Peers)
	}
	if maxReplicas < 0 {
		maxReplicas = 0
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

// formatSize returns a human-readable file size string.
func formatSize(bytes int64) string {
	const (
		KB = 1024
		MB = KB * 1024
		GB = MB * 1024
	)
	switch {
	case bytes >= GB:
		return fmt.Sprintf("%.1f GB", float64(bytes)/float64(GB))
	case bytes >= MB:
		return fmt.Sprintf("%.1f MB", float64(bytes)/float64(MB))
	case bytes >= KB:
		return fmt.Sprintf("%.1f KB", float64(bytes)/float64(KB))
	default:
		return fmt.Sprintf("%d B", bytes)
	}
}

// truncate shortens a string to maxLen, adding "..." if truncated.
func truncate(s string, maxLen int) string {
	if len(s) <= maxLen {
		return s
	}
	if maxLen <= 3 {
		return s[:maxLen]
	}
	return s[:maxLen-3] + "..."
}

// parseCommandSummary extracts a human-readable summary from a Raft log command.
func parseCommandSummary(cmd json.RawMessage) string {
	var parsed struct {
		Type    string          `json:"type"`
		Payload json.RawMessage `json:"payload"`
	}
	if err := json.Unmarshal(cmd, &parsed); err != nil {
		return "(unparseable)"
	}

	switch parsed.Type {
	case "PUT_FILE":
		var payload struct {
			FileMeta struct {
				FileName string   `json:"fileName"`
				Size     int64    `json:"size"`
				ChunkIDs []string `json:"chunkIds"`
			} `json:"fileMeta"`
		}
		if err := json.Unmarshal(parsed.Payload, &payload); err == nil {
			return fmt.Sprintf("PUT_FILE %s (%s, %d chunks)",
				payload.FileMeta.FileName,
				formatSize(payload.FileMeta.Size),
				len(payload.FileMeta.ChunkIDs))
		}
	case "DELETE_FILE":
		var payload struct {
			FileName string `json:"fileName"`
		}
		if err := json.Unmarshal(parsed.Payload, &payload); err == nil {
			return fmt.Sprintf("DELETE_FILE %s", payload.FileName)
		}
	case "LOCK_FILE":
		var payload struct {
			FileName string `json:"fileName"`
			NodeID   int    `json:"nodeId"`
		}
		if err := json.Unmarshal(parsed.Payload, &payload); err == nil {
			return fmt.Sprintf("LOCK_FILE %s (by node %d)", payload.FileName, payload.NodeID)
		}
	case "UNLOCK_FILE":
		var payload struct {
			FileName string `json:"fileName"`
		}
		if err := json.Unmarshal(parsed.Payload, &payload); err == nil {
			return fmt.Sprintf("UNLOCK_FILE %s", payload.FileName)
		}
	}

	return parsed.Type
}
