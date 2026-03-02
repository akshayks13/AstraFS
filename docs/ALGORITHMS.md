# AstraFS — Distributed Algorithms Documentation

This document explains **each distributed algorithm** used in AstraFS, **why it is needed**, and **how they work together**.

---

## Architecture Overview

```mermaid
graph TD
    Client["💻 Client Request<br/>(Upload/Download/Lock)"] 
    
    subgraph Cluster["AstraFS Distributed Cluster"]
        subgraph Node["Inside an AstraFS Node"]
            
            subgraph NW["🌐 API Interface"]
                API["HTTP API Handler<br/>(handler.go)"]
                Proxy["Leader Reverse Proxy<br/>Auto-forwards to Leader"]
                API --> Proxy
            end
            
            subgraph Sync["🚦 Concurrency Control"]
                direction LR
                RA["Ricart-Agrawala Mutual Exclusion<br/>(lock.go)"]
                WFG["Wait-For Graph Deadlock Detection<br/>(deadlock.go)"]
                RA -.->|Monitored by| WFG
            end
            
            subgraph Protocol["⚙️ Distributed Protocols"]
                direction LR
                TPC["Two-Phase Commit (2PC)<br/>(twophase.go)"]
                Raft["Raft Consensus Engine<br/>(raft.go)"]
            end
            
            subgraph Storage["💾 Storage Layer"]
                direction LR
                SM["Replicated State Machine<br/>Metadata (statemachine.go)"]
                CS["Chunk Storage Engine<br/>Data Chunks (chunk.go)"]
            end
            
            Proxy -->|"Lock / Unlock"| RA
            Proxy -->|"File Upload (Replicate Chunks)"| TPC
            Proxy -->|"Commit Metadata / Leader Election"| Raft
            
            Raft ==>|"Applies Log Entries"| SM
            TPC ==>|"Writes Data Blocks"| CS
        end
        
        Peers["☁️ Other Peer Nodes in Cluster"]
        
        Raft <-->|"RPC AppendEntries / RequestVote"| Peers
        TPC <-->|"Phase 1 (Prepare) / Phase 2 (Commit)"| Peers
        RA <-->|"Request / Reply / Defer"| Peers
    end
    
    Client -->|"HTTP GET/POST/PUT/DELETE"| API
    
    classDef default fill:#f9f9f9,stroke:#333,stroke-width:1px
    classDef primary fill:#e3f2fd,stroke:#1565c0,stroke-width:2px,color:#000
    classDef accent fill:#fff3e0,stroke:#e65100,stroke-width:2px,color:#000
    classDef storage fill:#e8f5e9,stroke:#2e7d32,stroke-width:2px,color:#000
    
    class API,Proxy,Raft,TPC,RA,WFG primary
    class SM,CS storage
    class Client,Peers accent
```
---

## 1. Raft Consensus Algorithm

**File:** `internal/raft/raft.go`

### What It Does

Raft is a **consensus algorithm** that ensures all nodes in the cluster agree on the same data. It does three things:

1. **Leader Election** — The cluster elects one node as the "leader". All write operations go through the leader. If the leader crashes, a new leader is automatically elected.

2. **Log Replication** — When the leader receives a write (e.g., "file X was uploaded"), it records this in its log and replicates the log entry to all followers. Once a **majority** of nodes have the entry, it's considered committed.

3. **Heartbeats** — The leader sends periodic heartbeat messages to followers to maintain authority. If followers don't hear from the leader within a timeout, they start a new election.

### Why It's Needed

Without Raft, there is **no single source of truth**. If two nodes independently accept different file uploads or lock requests, the cluster state becomes inconsistent. Raft guarantees:

- **One leader at a time** — no conflicting decisions
- **Majority agreement** — data survives even if minority nodes crash  
- **Automatic recovery** — if the leader dies, a new one is elected in < 1 second

### How It Works in AstraFS

```
1. Client uploads file → request goes to Leader
2. Leader creates log entry: "File X stored with chunks [A, B, C]"
3. Leader sends this entry to Follower 1 and Follower 2
4. Once 2/3 nodes acknowledge → entry is COMMITTED
5. Committed entry is applied to the State Machine on all nodes
6. All nodes now know about File X
```

### Key Parameters

| Parameter | Value | Purpose |
|-----------|-------|---------|
| Election timeout | 300-600ms (random) | Prevents election ties |
| Heartbeat interval | 200ms | Leader announces it's alive |
| Majority required | ⌊N/2⌋ + 1 | 2 out of 3 nodes must agree |

---

## 2. Ricart–Agrawala Algorithm (Distributed Mutual Exclusion)

**File:** `internal/lock/lock.go`

### What It Does

Ricart–Agrawala is a **distributed mutual exclusion** algorithm. It ensures that **only one node at a time** can write to a specific file. It uses **Lamport logical clocks** to order requests fairly.

### Why It's Needed

Imagine two users on different machines both try to upload a new version of `report.pdf` at the same time. Without mutual exclusion:
- Node 1 writes chunks [A, B] 
- Node 2 writes chunks [C, D]
- The file ends up corrupted (mix of old and new chunks)

Ricart–Agrawala prevents this by making nodes **request permission** from all peers before writing.

### Why Not Just Use Raft for Locking?

Raft gives you **consistent state** (everyone agrees on who holds the lock), but it doesn't give you a **fair ordering mechanism** for concurrent lock requests. Ricart–Agrawala provides:

- **Fair ordering** via Lamport timestamps — first-come-first-served
- **No starvation** — every requester eventually gets the lock
- **Decentralized** — no single lock server bottleneck

Raft records the lock *after* it's acquired (so all nodes know about it). Ricart–Agrawala is the *mechanism* to acquire it.

### How It Works

```
Node 1 wants to write to "report.pdf":

1. Node 1 increments its Lamport clock: timestamp = 5
2. Node 1 sends REQUEST(timestamp=5, nodeID=1) to Node 2 and Node 3
3. Node 2 checks:
   - Am I using "report.pdf"? No → send REPLY immediately
4. Node 3 checks:
   - Am I using "report.pdf"? No → send REPLY immediately
5. Node 1 receives REPLY from Node 2 and Node 3
6. Node 1 enters critical section → writes to "report.pdf"
7. Node 1 finishes → sends RELEASE to all

Conflict scenario:
- If Node 3 is ALSO requesting "report.pdf" with timestamp=7:
  - Node 1's timestamp (5) < Node 3's timestamp (7)
  - Node 3 DEFERS its reply to Node 1
  - Node 1 gets the lock first (lower timestamp = higher priority)
  - After Node 1 releases, Node 3 gets the deferred reply and proceeds
```

---

## 3. Wait-For Graph + DFS (Deadlock Detection)

**File:** `internal/deadlock/deadlock.go`

### What It Does

The Wait-For Graph (WFG) detects **deadlocks** — situations where two or more nodes are waiting for each other in a cycle, and none can proceed.

### Why It's Needed

Consider this scenario:
```
Node 1 holds lock on "file_A", wants lock on "file_B"
Node 2 holds lock on "file_B", wants lock on "file_A"
```
Both nodes are waiting for each other forever — this is a **deadlock**. Without detection, the system freezes.

### How It Works

```
Wait-For Graph:
  Node 1 ──waits──▶ Node 2
  Node 2 ──waits──▶ Node 1   ← CYCLE DETECTED!

Detection:
1. Leader maintains the WFG as an adjacency list
2. Every 2 seconds, leader runs DFS (depth-first search) on the graph
3. If DFS finds a cycle → deadlock exists
4. Resolution: abort the "youngest" transaction (highest node ID)
5. Release the victim's locks → other nodes can proceed
```

---

## 4. Two-Phase Commit (2PC)

**File:** `internal/transaction/twophase.go`

### What It Does

2PC ensures that when a file is replicated across multiple nodes, **either ALL replicas succeed or NONE do**. This is called **atomicity**.

### Why It's Needed

When you upload a file, it's split into chunks and each chunk is stored on multiple nodes (replication factor = 3). Without 2PC:
```
Upload "data.csv" → chunked into [chunk_A, chunk_B]
  - chunk_A stored on Node 1 ✅, Node 2 ✅, Node 3 ✅
  - chunk_B stored on Node 1 ✅, Node 2 ✅, Node 3 ❌ (disk full!)

Result: Node 3 has an incomplete file — data corruption
```

With 2PC, if ANY node fails, ALL nodes roll back. The file either fully exists everywhere, or doesn't exist at all.

### How It Works

```
Phase 1 — PREPARE:
  Leader: "I want to store chunk_A on all of you. Can you do it?"
  Node 1: writes chunk to temp directory → votes YES
  Node 2: writes chunk to temp directory → votes YES
  Node 3: disk full → votes NO

Phase 2 — Decision:
  All YES? → Leader sends COMMIT → nodes move chunks from temp to permanent
  Any NO?  → Leader sends ABORT  → nodes delete temp chunks

In this example: Node 3 voted NO → ABORT → Node 1 and Node 2 delete temp chunks
```

---

## How the Algorithms Work Together

```
                    Upload "report.pdf"
                          │
                ┌─────────▼──────────┐
                │  Ricart–Agrawala   │  Step 1: Acquire distributed lock
                │  (Mutual Exclusion) │         (prevents concurrent writes)
                └─────────┬──────────┘
                          │
                ┌─────────▼──────────┐
                │  Two-Phase Commit  │  Step 2: Replicate chunks atomically
                │  (Atomic Replication)│        (all replicas or none)
                └─────────┬──────────┘
                          │
                ┌─────────▼──────────┐
                │  Raft Consensus    │  Step 3: Commit metadata to all nodes
                │  (Metadata)         │         ("report.pdf" = [chunk_A, chunk_B])
                └─────────┬──────────┘
                          │
                ┌─────────▼──────────┐
                │  Ricart–Agrawala   │  Step 4: Release lock
                │  (Release)          │
                └─────────┘──────────┘

Meanwhile, in the background:
  Deadlock Detector watches for circular wait dependencies
```

---

## Is Anything Redundant?

**No.** Each algorithm solves a different problem:

| Problem | Algorithm | What Happens Without It |
|---------|-----------|------------------------|
| Who is the leader? Where is the metadata? | **Raft** | Nodes disagree on cluster state |
| Two users editing same file simultaneously | **Ricart–Agrawala** | Data corruption from concurrent writes |
| Circular lock dependencies | **Wait-For Graph** | System freezes (deadlock) |
| Partial replication failures | **Two-Phase Commit** | Some nodes have incomplete files |

They are **complementary**, not redundant:
- **Raft** ensures all nodes have the **same view** of the world
- **Ricart–Agrawala** ensures only **one writer at a time** per file
- **2PC** ensures all-or-nothing for **data replication**
- **WFG** ensures the lock system **never gets stuck**
