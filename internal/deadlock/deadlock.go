package deadlock

import (
	"log"
	"sync"
	"time"
)

// WaitForGraph maintains a Wait-For Graph for deadlock detection.
// Nodes are identified by their node IDs.
type WaitForGraph struct {
	mu sync.Mutex

	// Adjacency list: nodeID -> set of nodeIDs it is waiting for
	edges map[int]map[int]map[string]time.Time

	// Callback when a deadlock is detected — called with the victim node ID
	onDeadlock func(victimNodeID int)

	stopCh chan struct{}
}

// NewWaitForGraph creates a new WFG-based deadlock detector.
func NewWaitForGraph(onDeadlock func(int)) *WaitForGraph {
	return &WaitForGraph{
		edges:      make(map[int]map[int]map[string]time.Time),
		onDeadlock: onDeadlock,
		stopCh:     make(chan struct{}),
	}
}

// AddEdge records that `waiter` is waiting for `holder`.
func (wfg *WaitForGraph) AddEdge(waiter, holder int, requestID string) {
	wfg.mu.Lock()
	defer wfg.mu.Unlock()

	if wfg.edges[waiter] == nil {
		wfg.edges[waiter] = make(map[int]map[string]time.Time)
	}
	if wfg.edges[waiter][holder] == nil {
		wfg.edges[waiter][holder] = make(map[string]time.Time)
	}
	wfg.edges[waiter][holder][requestID] = time.Now().Add(10 * time.Second)
	log.Printf("[Deadlock] Edge added: node %d -> node %d", waiter, holder)
}

// RemoveEdge removes the wait-for edge from `waiter` to `holder`.
func (wfg *WaitForGraph) RemoveEdge(waiter, holder int, requestID string) {
	wfg.mu.Lock()
	defer wfg.mu.Unlock()

	if wfg.edges[waiter] != nil {
		delete(wfg.edges[waiter][holder], requestID)
		if len(wfg.edges[waiter][holder]) == 0 {
			delete(wfg.edges[waiter], holder)
		}
		if len(wfg.edges[waiter]) == 0 {
			delete(wfg.edges, waiter)
		}
	}
}

// RemoveNode removes all edges involving a node (when a lock is released or txn aborted).
func (wfg *WaitForGraph) RemoveNode(nodeID int) {
	wfg.mu.Lock()
	defer wfg.mu.Unlock()

	delete(wfg.edges, nodeID)
	for waiter, holders := range wfg.edges {
		delete(holders, nodeID)
		if len(holders) == 0 {
			delete(wfg.edges, waiter)
		}
	}
}

// DetectCycle runs DFS to find a cycle in the WFG.
// Returns the nodes involved in the cycle, or nil if no cycle.
func (wfg *WaitForGraph) DetectCycle() []int {
	wfg.mu.Lock()
	defer wfg.mu.Unlock()

	// Expire requests whose waiter could not notify this leader when it stopped waiting.
	now := time.Now()
	for waiter, holders := range wfg.edges {
		for holder, requests := range holders {
			for request, expires := range requests {
				if !expires.After(now) {
					delete(requests, request)
				}
			}
			if len(requests) == 0 {
				delete(holders, holder)
			}
		}
		if len(holders) == 0 {
			delete(wfg.edges, waiter)
		}
	}

	visited := make(map[int]bool)
	recStack := make(map[int]bool)
	parent := make(map[int]int)

	for node := range wfg.edges {
		if !visited[node] {
			if cycle := wfg.dfs(node, visited, recStack, parent); cycle != nil {
				return cycle
			}
		}
	}
	return nil
}

func (wfg *WaitForGraph) dfs(node int, visited, recStack map[int]bool, parent map[int]int) []int {
	visited[node] = true
	recStack[node] = true

	for neighbor := range wfg.edges[node] {
		if !visited[neighbor] {
			parent[neighbor] = node
			if cycle := wfg.dfs(neighbor, visited, recStack, parent); cycle != nil {
				return cycle
			}
		} else if recStack[neighbor] {
			// Found cycle — reconstruct it
			cycle := []int{neighbor, node}
			curr := node
			for curr != neighbor {
				curr = parent[curr]
				if curr != neighbor {
					cycle = append(cycle, curr)
				}
			}
			return cycle
		}
	}

	recStack[node] = false
	return nil
}

// StartPeriodicDetection runs deadlock detection every interval.
// Only the leader should call this.
func (wfg *WaitForGraph) StartPeriodicDetection(interval time.Duration) {
	go func() {
		ticker := time.NewTicker(interval)
		defer ticker.Stop()

		for {
			select {
			case <-wfg.stopCh:
				return
			case <-ticker.C:
				cycle := wfg.DetectCycle()
				if cycle != nil {
					log.Printf("[Deadlock] Cycle detected involving nodes: %v", cycle)
					// Abort youngest node (highest ID as heuristic)
					victim := cycle[0]
					for _, n := range cycle {
						if n > victim {
							victim = n
						}
					}
					log.Printf("[Deadlock] Aborting victim node %d", victim)
					wfg.RemoveNode(victim)
					if wfg.onDeadlock != nil {
						wfg.onDeadlock(victim)
					}
				}
			}
		}
	}()
}

// Stop stops periodic detection.
func (wfg *WaitForGraph) Stop() {
	close(wfg.stopCh)
}

// GetEdges returns a copy of the current edges (for monitoring).
func (wfg *WaitForGraph) GetEdges() map[int][]int {
	wfg.mu.Lock()
	defer wfg.mu.Unlock()

	result := make(map[int][]int)
	for waiter, holders := range wfg.edges {
		for holder := range holders {
			result[waiter] = append(result[waiter], holder)
		}
	}
	return result
}
