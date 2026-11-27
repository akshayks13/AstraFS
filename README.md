<p align="center">
  <img src="docs/images/astrafs-logo.png" alt="AstraFS network logo" width="410">
</p>

<p align="center">A distributed file storage prototype with Raft metadata replication.</p>

<p align="center">
  <a href="#quick-start">Quick Start</a> ·
  <a href="#architecture-overview">Architecture</a> ·
  <a href="#distributed-algorithms">Algorithms</a> ·
  <a href="#api-reference">API</a> ·
  <a href="#interactive-cli">CLI</a>
</p>

Run the [local demo](docs/DEMO_COMMANDS.md) or the [three-machine demo](docs/DEMO_MULTI_SYSTEM.md). The [algorithm guide](docs/ALGORITHMS.md) explains how the protocols fit together.

---

## Architecture Overview

<p align="center">
  <img src="docs/images/architecture.png" alt="Clients reach any node’s HTTP API. Separate paths show locking, chunk replication and Raft metadata across the cluster." width="900">
</p>

### Metadata and Chunk Storage

| Layer | Contents | Storage |
|-------|----------|---------|
| Metadata | Filenames, ordered chunk IDs, replica locations and locks | Each node saves its Raft state to `<data-dir>/raft-state.json` and replays committed entries on startup. |
| File data | Raw file bytes split into chunks | The leader stores each chunk locally and confirms a quorum of disk copies before proposing file metadata. |

Upload, edit and delete requests go to the leader. Reads use the receiving node's applied metadata, which can lag while the node catches up. Explicit lock and unlock requests run on the node you contact, which submits its lock metadata to Raft.

### How Chunking Works

<p align="center">
  <img src="docs/images/chunking.png" alt="A 3.2 MiB file split into four chunks and copied to three healthy nodes" width="820">
</p>

- The default chunk size is 1 MiB (`1048576` bytes). A 1 GiB file has 1024 chunks at that setting.
- A chunk ID is a hexadecimal SHA-256 digest of the filename, zero-based chunk index, and chunk bytes. Changed bytes get a new ID.
- The replication factor includes the leader. With the default of 3, the leader selects up to two peers from its configured list. A write needs two confirmed copies when three replicas are selected.
- Nodes store chunk contents as raw files under `<data-dir>/chunks/<chunkID>`.

```bash
ls -la ./data/node1/chunks/
curl 'http://localhost:8001/chunks?format=text'
```

### Cluster Size

In this prototype, cluster membership comes from the startup flags. Configure each node with the addresses of all other nodes before starting the cluster. Raft needs a majority of the configured nodes. A three-node cluster needs two, and a four-node cluster needs three. Use three nodes for the demos. To run a standalone node, omit `--peers`. It elects itself and keeps one copy.

---

## Networking

Nodes communicate over plain HTTP. Use loopback for local testing or a trusted LAN for the multi-machine demo. The demo addresses must be reachable from every participating machine.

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

If UFW blocks the demo port, allow inbound TCP 8001 on the LAN.

```bash
sudo ufw allow 8001/tcp
```

---

## Quick Start

### Build

From the repository root, build with Go 1.24.3 or later. The bundled executables target Apple Silicon macOS. Build from source for other platforms or after changing the code.

```bash
go build -o astrafs ./cmd/node
```

### Start a Cluster

Each node needs a unique positive ID and a list of all other peers. Use a separate data directory for each process on a shared machine.

In the three-machine example, each node listens on port 8001.

```bash
# Machine 1 (192.168.1.10)
./astrafs --id=1 --host=192.168.1.10 --port=8001 --peers=192.168.1.20:8001,192.168.1.30:8001

# Machine 2 (192.168.1.20)
./astrafs --id=2 --host=192.168.1.20 --port=8001 --peers=192.168.1.10:8001,192.168.1.30:8001

# Machine 3 (192.168.1.30)
./astrafs --id=3 --host=192.168.1.30 --port=8001 --peers=192.168.1.10:8001,192.168.1.20:8001
```

For local testing, start one node per terminal.

```bash
# Terminal 1
./scripts/start.sh 1 8001 localhost

# Terminal 2
./scripts/start.sh 2 8002 localhost

# Terminal 3
./scripts/start.sh 3 8003 localhost
```

The launcher builds the node from source, uses ports 8001–8003, and stores data in `./data/node1`, `./data/node2` and `./data/node3`.

To supply the local settings manually, run one command per terminal.

```bash
./astrafs --id=1 --host=localhost --port=8001 --peers=localhost:8002,localhost:8003 --data-dir=./data/node1
./astrafs --id=2 --host=localhost --port=8002 --peers=localhost:8001,localhost:8003 --data-dir=./data/node2
./astrafs --id=3 --host=localhost --port=8003 --peers=localhost:8001,localhost:8002 --data-dir=./data/node3
```

Wait for `/status` to show the elected leader. For the local cluster, run `curl http://localhost:8001/status?format=text`.

---

## Interactive CLI

The interactive CLI supports file operations and cluster inspection.

```bash
# Build the CLI
go build -o astrafs-cli ./cmd/cli

# Run (defaults to localhost:8001)
./astrafs-cli

# Connect to a different node
./astrafs-cli localhost:8002
```

| Menu | Options |
|------|---------|
| Files | Upload, list, download, view, edit, inspect, delete, lock and unlock |
| Cluster | Node status, metadata, local chunks, Raft log, health and switch node |

---

## Failover and Recovery

<p align="center">
  <img src="docs/images/fault_tolerance.png" alt="Leader failure, follower failure, loss of a majority and node recovery" width="820">
</p>

- With two of three nodes reachable, they can elect a new leader and commit metadata. Chunks remain readable if a reachable copy exists.
- With only one node reachable, Raft cannot commit new metadata. An isolated leader returns HTTP 503 when it cannot confirm a chunk quorum or metadata commit.
- Nodes restore committed metadata from disk after restart and catch up with the leader. Keep each node’s data directory to preserve the file index and chunks across a full restart. Downloads can fetch missing chunks from reachable replicas on demand.

Existing chunks from the earlier in-memory version may remain on disk without a file index. The new version only persists metadata it receives and commits.

---

## API Reference

Any node accepts file requests. Upload, edit and delete are forwarded to the leader. Lock and unlock run on the receiving node.

Replace `NODE_IP:8001` with a node address such as `localhost:8001`. Where shown, `?format=text` switches the response to plain text.

### Check Cluster Status

```bash
# JSON output (default)
curl http://NODE_IP:8001/status

# Pretty text output
curl "http://NODE_IP:8001/status?format=text"
```

Returns node role, leader info, file count, lock count, and metrics.

### Health Check

```bash
curl http://NODE_IP:8001/health
```

Simple health check for monitoring.

### Upload a File

```bash
curl -X POST -F "file=@myfile.txt" http://NODE_IP:8001/upload
```

Uploading the same filename preserves `createdAt` and refreshes `updatedAt`. Upload and edit report success after the new chunks reach quorum and Raft applies the file metadata. If a response says the metadata commit could not be confirmed, check the file state before retrying.

### List All Files

```bash
# JSON output
curl http://NODE_IP:8001/files

# Pretty table output
curl "http://NODE_IP:8001/files?format=text"
```

Returns all files with name, size, chunk count, timestamps, and lock status.

### Download a File

```bash
curl http://NODE_IP:8001/download/myfile.txt -o downloaded.txt
```

### View File Content (Inline)

```bash
curl http://NODE_IP:8001/file/myfile.txt
curl "http://NODE_IP:8001/file/myfile.txt?format=text"  # plain text
```

Returns the file content as a JSON response (useful for text files).

### View File Info (Metadata)

```bash
curl http://NODE_IP:8001/file/myfile.txt/info
curl "http://NODE_IP:8001/file/myfile.txt/info?format=text"  # formatted
```

Returns detailed metadata: size, chunk IDs, chunk locations, lock status, timestamps.

### View Chunks on a Node

```bash
# See all chunks stored on this specific node
curl "http://NODE_IP:8001/chunks?format=text"
```

Lists chunks stored on the receiving node, with local sizes and file or replica information from its applied metadata.

### Edit a File

```bash
curl -X PUT -d "new file content here" http://NODE_IP:8001/file/myfile.txt
```

Replaces the content of an existing, unlocked file. Send a nonempty body. The previous version remains readable while the replacement chunks are being stored.

### Lock a File

```bash
curl -X POST http://NODE_IP:8001/lock/myfile.txt
```

Sends an explicit lock request through the receiving node. Every configured peer must grant the request, and Raft must commit the lock. Upload, edit and delete return HTTP 409 while the lock is held.

### Unlock a File

```bash
curl -X POST http://NODE_IP:8001/unlock/myfile.txt
```

Send the unlock request to the node that acquired the lock.

### Delete a File

```bash
curl -X DELETE http://NODE_IP:8001/delete/myfile.txt
```

The leader commits deletion of the file metadata. Unreferenced chunks from deletes, edits and failed writes remain on disk. AstraFS does not yet reclaim them automatically.

### View Metrics

```bash
curl http://NODE_IP:8001/metrics
```

### View Replicated Metadata

```bash
curl "http://NODE_IP:8001/metadata?format=text"
```

Shows the file metadata and locks applied on the receiving node. Followers can lag behind the leader.

### View Raft Consensus Log

```bash
curl "http://NODE_IP:8001/raft/log?format=text"
```

Shows the receiving node’s Raft log, including each entry’s term, commit status and a command summary.

---

## Distributed Algorithms

See the [algorithm guide](docs/ALGORITHMS.md) for message flows and implementation details.

### Raft Consensus

<p align="center">
  <img src="docs/images/raft.png" alt="Raft leader election, log replication and heartbeats" width="820">
</p>

Raft elects a leader and commits metadata once a majority stores the entry durably. The leader sends heartbeats every 200 ms to keep followers informed.

### Ricart–Agrawala Mutual Exclusion

<p align="center">
  <img src="docs/images/ricart_agrawala.png" alt="A lock requester collects replies from its peers using Lamport ordering" width="760">
</p>

An explicit lock request goes to the peers. Lamport timestamps and node IDs order competing requests. When a node unlocks a file, it sends any replies it deferred for that file.

### Wait-For Graph Deadlock Detection

<p align="center">
  <img src="docs/images/waitfor_graph.png" alt="Two nodes wait on each other until the detector aborts the higher-ID node's pending requests" width="760">
</p>

The leader records which nodes are waiting for each other. A depth-first search runs every two seconds. When it finds a cycle, the detector aborts pending requests on the highest-ID node in the cycle. That node still needs to release locks it already holds.

### Quorum-Based Replication

<p align="center">
  <img src="docs/images/quorum_replication.png" alt="The leader and one peer confirm a two-of-three chunk quorum while the third peer fails" width="760">
</p>

The coordinator prepares chunk copies on selected peers and counts the leader toward the quorum. Each chunk needs a majority of confirmed disk copies for the write to succeed. After quorum is confirmed, other replicas get a short chance to finish before the write moves on.

### Upload Workflow

<p align="center">
  <img src="docs/images/combined_workflow.png" alt="The leader checks for a lock, confirms chunk replication, and waits for Raft to commit the file metadata" width="820">
</p>

---

## CLI Flags

| Flag | Default | Description |
|------|---------|-------------|
| `--id` | *required* | Unique node ID (positive integer) |
| `--host` | `0.0.0.0` | Host/IP to bind to |
| `--port` | `8000` | HTTP listen port |
| `--peers` | empty | Comma-separated addresses of the other nodes (`host:port`). Supply all other nodes for the demo cluster. |
| `--data-dir` | `./data` | Directory for chunk storage |
| `--chunk-size` | `1048576` | Chunk size in bytes (1 MiB) |
| `--replication-factor` | `3` | Number of replicas per chunk |

---

## Project Structure

```
AstraFS/
├── cmd/
│   ├── node/                  # HTTP node
│   └── cli/                   # Interactive CLI
├── internal/
│   ├── api/                   # HTTP handlers and leader forwarding
│   ├── config/                # Node flags
│   ├── deadlock/              # Wait-for graph and cycle detection
│   ├── lock/                  # Ricart–Agrawala lock coordinator
│   ├── monitor/               # Metrics
│   ├── raft/                  # Election, heartbeats and log replication
│   ├── statemachine/          # Replicated metadata
│   ├── storage/               # Chunk storage
│   └── transaction/           # Quorum replication
├── scripts/start.sh           # Local node launcher
├── docs/
│   ├── ALGORITHMS.md
│   ├── DEMO_COMMANDS.md
│   ├── DEMO_MULTI_SYSTEM.md
│   └── images/
└── go.mod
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
