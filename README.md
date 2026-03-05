<p align="center">
  <img src="docs/images/logo.png" alt="AstraFS Logo" width="280">
</p>

<h3 align="center">A Raft-Coordinated, Transaction-Safe Distributed File Storage System in Go</h3>

<p align="center">
  <a href="#quick-start">Quick Start</a> •
  <a href="#architecture-overview">Architecture</a> •
  <a href="#distributed-algorithms">Algorithms</a> •
  <a href="#api-reference">API</a> •
  <a href="#interactive-cli">CLI</a>
</p>

---

AstraFS is a distributed file storage system demonstrating advanced distributed systems principles:

- **Raft Consensus** — Leader election, log replication, and metadata consistency
- **Ricart–Agrawala** — Distributed mutual exclusion for concurrent write prevention
- **Wait-For Graph** — Deadlock detection via DFS cycle detection
- **Quorum-Based Replication** — Majority-based chunk replication across nodes
- **Chunk Storage** — Files split into fixed-size chunks with configurable replication
- **Leader Auto-Forwarding** — Any node accepts requests; writes are transparently forwarded to the leader

> For detailed algorithm explanations, see [docs/ALGORITHMS.md](docs/ALGORITHMS.md)

---

## Architecture Overview

<p align="center">
  <img src="docs/images/architecture.png" alt="AstraFS Architecture" width="600">
</p>

### Metadata vs. Chunk Storage

AstraFS separates **metadata** from **chunk data**:

| Layer | What | Where | Consistency |
|-------|------|-------|-------------|
| **Metadata** | File names, chunk IDs, chunk locations, locks | Replicated to **all nodes** via Raft log | Strong (Raft consensus) |
| **Chunk Data** | Actual file content (split into fixed-size chunks) | Stored on **configurable replicas** (default 3) | Replicated via Quorum |

**Key point:** Every node has a full copy of metadata. When you query `/files` or `/status`, any node can answer. Write operations (upload, delete, edit) are forwarded to the leader automatically.

### How Chunking Works

<p align="center">
  <img src="docs/images/chunking.png" alt="File Chunking and Replication" width="550">
</p>

When you upload a file, AstraFS splits it into **fixed-size chunks** (default 1MB each):

```
┌──────────────────────────────────────────────────────────┐
│  report.pdf (3.2 MB)                                     │
└──────────────────────────────────────────────────────────┘
                         │  Split by chunk size (1MB)
                         ▼
  ┌──────────┐  ┌──────────┐  ┌──────────┐  ┌──────────┐
  │ Chunk 0  │  │ Chunk 1  │  │ Chunk 2  │  │ Chunk 3  │
  │  1.0 MB  │  │  1.0 MB  │  │  1.0 MB  │  │  0.2 MB  │
  │ a1b2c3.. │  │ d4e5f6.. │  │ 78901a.. │  │ bc23de.. │
  └──────────┘  └──────────┘  └──────────┘  └──────────┘
                         │  Replicate to nodes (Quorum)
                         ▼
  Node 1: [chunk0, chunk1, chunk2, chunk3]  ← full copy
  Node 2: [chunk0, chunk1, chunk2, chunk3]  ← full copy
  Node 3: [chunk0, chunk1, chunk2, chunk3]  ← full copy
```

**Key details:**
- **Chunk size** = `--chunk-size` flag (default 1MB). A 1GB file = 1024 chunks.
- **Chunk ID** = SHA-256 hash of `fileName + chunkIndex` (deterministic).
- **Replication** = each chunk is copied to up to `--replication-factor` nodes (default 3 = all nodes).
- **Chunks are NOT distributed** — they are **replicated**. Every node holds a full copy. This maximizes fault tolerance but uses more storage.
- **Chunks are stored on disk** as raw files at `<data-dir>/chunks/<chunkID>`.

**Where to see chunks:**
```bash
ls -la ./data/node1/chunks/    # Chunks on node 1
ls -la ./data/node2/chunks/    # Chunks on node 2
cat ./data/node1/chunks/<id>   # View raw chunk content
curl "http://localhost:8001/chunks?format=text"  # Pretty view via API
```

### Dynamic Cluster Size

AstraFS is **not limited to 3 nodes**. You can run any number of nodes — just pass all peer addresses via `--peers`. For Raft leader election to work, you need an **odd number of nodes** (3, 5, 7, ...) to avoid split-brain.

---

## Networking

Nodes communicate over **HTTP** on the local network. All machines must be on the **same network** (same WiFi/LAN).

### Find Your IP Address

```bash
# macOS
ipconfig getifaddr en0

# Linux
hostname -I | awk '{print $1}'
```

### Verify Connectivity

```bash
ping 192.168.1.20
```

On Linux, ensure the port is open:
```bash
sudo ufw allow 8000
```

---

## Quick Start

### Build

```bash
cd AstraFS
go build -o astrafs ./cmd/node/main.go
```

### Start a Cluster

You can use **any number of nodes**. Each node needs a unique ID and a list of all other peers.

**3-node example (3 machines):**

```bash
# Machine 1 (192.168.1.10)
./astrafs --id=1 --host=192.168.1.10 --port=8000 --peers=192.168.1.20:8000,192.168.1.30:8000

# Machine 2 (192.168.1.20)
./astrafs --id=2 --host=192.168.1.20 --port=8000 --peers=192.168.1.10:8000,192.168.1.30:8000

# Machine 3 (192.168.1.30)
./astrafs --id=3 --host=192.168.1.30 --port=8000 --peers=192.168.1.10:8000,192.168.1.20:8000
```

**Local testing (single machine — simplest way):**

```bash
# Terminal 1
./scripts/start.sh 1

# Terminal 2
./scripts/start.sh 2

# Terminal 3
./scripts/start.sh 3
```

This auto-configures ports (8001-8003) and stores data in `./data/node1/`, `./data/node2/`, `./data/node3/` inside the project so you can see the chunks.

**Or manually:**

```bash
./astrafs --id=1 --port=8001 --peers=localhost:8002,localhost:8003 --data-dir=./data/node1
./astrafs --id=2 --port=8002 --peers=localhost:8001,localhost:8003 --data-dir=./data/node2
./astrafs --id=3 --port=8003 --peers=localhost:8001,localhost:8002 --data-dir=./data/node3
```

Wait ~5 seconds for leader election. Use `/status` on any node to check.

---

## Interactive CLI

AstraFS comes with a menu-driven CLI — no need to remember curl commands:

```bash
# Build the CLI
go build -o astrafs-cli ./cmd/cli/main.go

# Run (defaults to localhost:8001)
./astrafs-cli

# Connect to a different node
./astrafs-cli localhost:8002
```

The CLI presents an interactive menu:
```
  ┌─── File Operations ──────────────────────────────┐
  │  1  Upload a file          8  Lock a file         │
  │  2  List all files         9  Unlock a file       │
  │  3  Download a file                               │
  │  4  View file content                             │
  │  5  Edit a file                                   │
  │  6  File info (metadata)                          │
  │  7  Delete a file                                 │
  ├─── Cluster Inspection ─────────────────────────-──┤
  │  10  Node status           14  Health check       │
  │  11  View metadata         15  Switch node        │
  │  12  View chunks                                  │
  │  13  Raft consensus log                           │
  ├─────────────────────────────────────────────────-─┤
  │  0   Exit                                         │
  └──────────────────────────────────────────────────-┘
```

Built with pure Go standard library — **no external CLI packages needed**.

---

### What Happens When Nodes Fail?

**Leader goes down (1 node fails):**
1. Followers detect missing heartbeats (~2-3 seconds)
2. A follower starts a new election
3. With 2/3 alive, it wins the election and becomes the new leader
4. Cluster continues operating normally

**2 nodes go down (only 1 alive):**
1. The remaining node starts elections but **cannot win** (needs 2/3 majority)
2. No new writes can be accepted
3. Previously stored data is still readable from local state

### What Happens When Nodes Come Back?

**Metadata (via Raft):** Automatically synced. The leader sends all missing log entries to the recovered node via `AppendEntries`. The node replays them and catches up fully.

**Chunks (on disk):** Only chunks that were replicated BEFORE the node went down exist on it. Any files uploaded while the node was offline will NOT have chunks on the recovered node. The file is still downloadable because the system fetches chunks from any node that has them.

---

## API Reference

> **All commands can be run against ANY node in the cluster.** Write operations are automatically forwarded to the leader. You do NOT need to know which node is the leader.

> **Pretty output:** Add `?format=text` to any GET endpoint for human-readable formatted output instead of JSON.

Replace `NODE_IP` with any node's IP address (your own machine works fine).

### Check Cluster Status

```bash
# JSON output (default)
curl http://NODE_IP:8000/status

# Pretty text output
curl "http://NODE_IP:8000/status?format=text"
```

Returns node role, leader info, file count, lock count, and metrics.

### Health Check

```bash
curl http://NODE_IP:8000/health
```

Simple health check for monitoring.

### Upload a File

```bash
curl -X POST -F "file=@myfile.txt" http://NODE_IP:8000/upload
```

> **Re-uploading:** If you upload a file with the same name, the old chunks are cleaned up and replaced. The `createdAt` timestamp is preserved, `updatedAt` is refreshed.

### List All Files

```bash
# JSON output
curl http://NODE_IP:8000/files

# Pretty table output
curl "http://NODE_IP:8000/files?format=text"
```

Returns all files with name, size, chunk count, timestamps, and lock status.

### Download a File

```bash
curl http://NODE_IP:8000/download/myfile.txt -o downloaded.txt
```

### View File Content (Inline)

```bash
curl http://NODE_IP:8000/file/myfile.txt
curl "http://NODE_IP:8000/file/myfile.txt?format=text"  # plain text
```

Returns the file content as a JSON response (useful for text files).

### View File Info (Metadata)

```bash
curl http://NODE_IP:8000/file/myfile.txt/info
curl "http://NODE_IP:8000/file/myfile.txt/info?format=text"  # formatted
```

Returns detailed metadata: size, chunk IDs, chunk locations, lock status, timestamps.

### View Chunks on a Node

```bash
# See all chunks stored on this specific node
curl "http://NODE_IP:8000/chunks?format=text"
```

Shows each chunk's ID, size, which file it belongs to, and where replicas are located. Useful for understanding how files are split and distributed across the cluster.

### Edit a File

```bash
curl -X PUT -d "new file content here" http://NODE_IP:8000/file/myfile.txt
```

Replaces the file content. The file must already exist (use upload to create new files).

### Lock a File

```bash
curl -X POST http://NODE_IP:8000/lock/myfile.txt
```

Acquires a distributed lock using Ricart–Agrawala. Prevents other nodes from modifying the file.

### Unlock a File

```bash
curl -X POST http://NODE_IP:8000/unlock/myfile.txt
```

### Delete a File

```bash
curl -X DELETE http://NODE_IP:8000/delete/myfile.txt
```

### View Metrics

```bash
curl http://NODE_IP:8000/metrics
```

### View Replicated Metadata

```bash
curl "http://NODE_IP:8000/metadata?format=text"
```

Shows all file metadata and locks replicated across the cluster via Raft. This data is **identical on every node**.

### View Raft Consensus Log

```bash
curl "http://NODE_IP:8000/raft/log?format=text"
```

Shows every command that was replicated through the Raft consensus protocol — including the term, commit status, and human-readable summaries like `PUT_FILE hello.txt (24 B, 1 chunks)`.

---

## Distributed Algorithms

AstraFS relies on four core distributed algorithms working in concert:

### Raft Consensus

<p align="center">
  <img src="docs/images/raft.png" alt="Raft Consensus Algorithm" width="550">
</p>

Raft handles **leader election**, **log replication**, and **heartbeats**. All metadata writes go through the elected leader and are committed once a majority of nodes acknowledge. If the leader crashes, a new election completes in under 1 second.

### Ricart–Agrawala Mutual Exclusion

<p align="center">
  <img src="docs/images/ricart_agrawala.png" alt="Ricart-Agrawala Algorithm" width="550">
</p>

Before modifying a file, a node must acquire a **distributed lock** by requesting permission from all peers. Lamport logical clocks ensure fair, first-come-first-served ordering — no starvation, no single lock server bottleneck.

### Wait-For Graph Deadlock Detection

<p align="center">
  <img src="docs/images/waitfor_graph.png" alt="Wait-For Graph Deadlock Detection" width="550">
</p>

The leader maintains a **Wait-For Graph** and runs **DFS cycle detection** every 2 seconds. If a circular dependency is found (deadlock), the youngest transaction is aborted to release locks.

### Quorum-Based Replication

<p align="center">
  <img src="docs/images/quorum_replication.png" alt="Quorum-Based Replication" width="550">
</p>

Quorum-based replication ensures chunk data reaches a **majority** of nodes. Phase 1 (Prepare) collects votes from replicas; Phase 2 selectively commits successful nodes and aborts failed ones. Uploads succeed as long as a quorum is reached — no single node failure can block an upload.

### How They Work Together

<p align="center">
  <img src="docs/images/combined_workflow.png" alt="Combined Upload Workflow" width="500">
</p>

### Fault Tolerance & Recovery

<p align="center">
  <img src="docs/images/fault_tolerance.png" alt="Fault Tolerance Scenarios" width="600">
</p>

---

## CLI Flags

| Flag | Default | Description |
|------|---------|-------------|
| `--id` | *required* | Unique node ID (positive integer) |
| `--host` | `0.0.0.0` | Host/IP to bind to |
| `--port` | `8000` | HTTP listen port |
| `--peers` | *required* | Comma-separated peer addresses (`host:port`) |
| `--data-dir` | `./data` | Directory for chunk storage |
| `--chunk-size` | `1048576` | Chunk size in bytes (default 1MB) |
| `--replication-factor` | `3` | Number of replicas per chunk |

---

## Project Structure

```
DS_Project/
├── cmd/node/main.go           # Entry point
├── internal/
│   ├── config/config.go       # CLI configuration
│   ├── raft/                  # Raft consensus engine
│   │   ├── raft.go            # Core (election, replication, heartbeats)
│   │   ├── log.go             # Log entry management
│   │   └── rpc.go             # RPC message types
│   ├── statemachine/          # Replicated state machine (metadata)
│   ├── lock/lock.go           # Ricart–Agrawala lock coordinator
│   ├── deadlock/deadlock.go   # Wait-For Graph deadlock detector
│   ├── transaction/replication.go # Quorum-based replication coordinator
│   ├── storage/chunk.go       # Chunk storage engine
│   ├── api/handler.go         # HTTP API handlers + leader proxy
│   └── monitor/monitor.go     # Metrics & monitoring
├── scripts/
│   ├── start.sh               # Node launcher (auto-config for local testing)
│   └── cli.sh                 # CLI tool (no curl needed)
├── docs/
│   ├── ALGORITHMS.md          # Detailed algorithm documentation
│   └── images/                # Architecture & algorithm diagrams
│       ├── logo.png
│       ├── architecture.png
│       ├── chunking.png
│       ├── raft.png
│       ├── ricart_agrawala.png
│       ├── waitfor_graph.png
│       ├── quorum_replication.png
│       ├── combined_workflow.png
│       └── fault_tolerance.png
├── data/                      # Chunk storage (created at runtime)
│   ├── node1/chunks/          # Chunks on node 1
│   ├── node2/chunks/          # Chunks on node 2
│   └── node3/chunks/          # Chunks on node 3
├── go.mod
├── .gitignore
└── README.md
```

---

## Algorithm Coverage

| Distributed Concept     | Algorithm               | File                            |
| ----------------------- | ----------------------- | ------------------------------- |
| Leader Election         | Raft                    | `internal/raft/raft.go`         |
| Consensus               | Raft                    | `internal/raft/raft.go`         |
| Log Replication         | Raft                    | `internal/raft/raft.go`         |
| Leader Forwarding       | HTTP Reverse Proxy      | `internal/api/handler.go`       |
| Mutual Exclusion        | Ricart–Agrawala         | `internal/lock/lock.go`         |
| Deadlock Detection      | Wait-For Graph + DFS    | `internal/deadlock/deadlock.go` |
| Distributed Transaction | Quorum-Based Replication | `internal/transaction/replication.go` |
| Failure Recovery        | Raft Re-election        | `internal/raft/raft.go`         |
