# AstraFS

**A Raft-Coordinated, Transaction-Safe Distributed File Storage System in Go**

AstraFS is a multi-machine distributed file storage system demonstrating advanced distributed systems principles:

- **Raft Consensus** — Leader election, log replication, and metadata consistency
- **Ricart–Agrawala** — Distributed mutual exclusion for concurrent write prevention
- **Wait-For Graph** — Deadlock detection via DFS cycle detection
- **Two-Phase Commit (2PC)** — Atomic chunk replication across nodes
- **Chunk Storage** — Files split into fixed-size chunks with configurable replication

> For detailed algorithm explanations, see [docs/ALGORITHMS.md](docs/ALGORITHMS.md)

---

## How Networking Works

AstraFS nodes communicate over **HTTP** on the local network. If all 3 machines are connected to the **same WiFi** or LAN, they can talk to each other using their IP addresses.

### Step 1: Find Your IP Address

On each machine, run:

```bash
# macOS
ipconfig getifaddr en0

# Linux
hostname -I | awk '{print $1}'
```

This gives you your machine's LAN IP (e.g., `192.168.1.10`).

### Step 2: Make Sure Machines Can Reach Each Other

From Machine 1, test connectivity:
```bash
ping 192.168.1.20   # Machine 2's IP
ping 192.168.1.30   # Machine 3's IP
```

### Step 3: Make Sure Port 8000 Is Open

On macOS, the port is open by default. On Linux, you may need:
```bash
sudo ufw allow 8000
```

That's it — **same WiFi = same network = nodes can communicate**.

---

## Running the System (Terminal Commands)

### Build

On **each machine**, clone/copy the project and build:

```bash
cd AstraFS
go build -o astrafs ./cmd/node/main.go
```

### Start the Cluster

Suppose your 3 machines have these IPs:
- Machine 1: `192.168.1.10`
- Machine 2: `192.168.1.20`
- Machine 3: `192.168.1.30`

**On Machine 1's terminal:**
```bash
./astrafs --id=1 --port=8000 --peers=192.168.1.20:8000,192.168.1.30:8000 --data-dir=./data
```

**On Machine 2's terminal:**
```bash
./astrafs --id=2 --port=8000 --peers=192.168.1.10:8000,192.168.1.30:8000 --data-dir=./data
```

**On Machine 3's terminal:**
```bash
./astrafs --id=3 --port=8000 --peers=192.168.1.10:8000,192.168.1.20:8000 --data-dir=./data
```

Wait ~5 seconds — one node will become the **leader**.

---

### Test Commands (Run from Any Machine)

Replace `LEADER_IP` with the IP of whichever node became leader.

**Check cluster status (run on each node):**
```bash
curl http://192.168.1.10:8000/status
curl http://192.168.1.20:8000/status
curl http://192.168.1.30:8000/status
```

Look for `"role": "leader"` — that's your leader node.

**Upload a file (must go to leader):**
```bash
curl -X POST -F "file=@myfile.txt" http://LEADER_IP:8000/upload
```

**List all files:**
```bash
curl http://LEADER_IP:8000/files
```

**Download a file:**
```bash
curl http://LEADER_IP:8000/download/myfile.txt -o downloaded_file.txt
```

**Lock a file (prevent others from writing):**
```bash
curl -X POST http://LEADER_IP:8000/lock/myfile.txt
```

**Unlock a file:**
```bash
curl -X POST http://LEADER_IP:8000/unlock/myfile.txt
```

**Delete a file:**
```bash
curl -X DELETE http://LEADER_IP:8000/delete/myfile.txt
```

**View metrics:**
```bash
curl http://LEADER_IP:8000/metrics
```

### Test Leader Failover

1. Kill the leader node (Ctrl+C on that terminal)
2. Wait 3–5 seconds
3. Check status on remaining nodes:
```bash
curl http://192.168.1.20:8000/status
curl http://192.168.1.30:8000/status
```
One of them will now report `"role": "leader"`.

---

## CLI Flags

| Flag | Default | Description |
|------|---------|-------------|
| `--id` | *required* | Unique node ID (positive integer) |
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
│   ├── statemachine/          # Replicated state machine
│   ├── lock/lock.go           # Ricart–Agrawala lock coordinator
│   ├── deadlock/deadlock.go   # Wait-For Graph deadlock detector
│   ├── transaction/twophase.go # 2PC transaction coordinator
│   ├── storage/chunk.go       # Chunk storage engine
│   ├── api/handler.go         # HTTP API handlers
│   └── monitor/monitor.go     # Metrics & monitoring
├── docs/
│   └── ALGORITHMS.md          # Detailed algorithm documentation
├── scripts/
│   └── start.sh               # Helper start script
├── go.mod
└── README.md
```

---

## Algorithm Coverage

| Distributed Concept     | Algorithm               | File                            |
| ----------------------- | ----------------------- | ------------------------------- |
| Leader Election         | Raft                    | `internal/raft/raft.go`         |
| Consensus               | Raft                    | `internal/raft/raft.go`         |
| Log Replication         | Raft                    | `internal/raft/raft.go`         |
| Mutual Exclusion        | Ricart–Agrawala         | `internal/lock/lock.go`         |
| Deadlock Detection      | Wait-For Graph + DFS    | `internal/deadlock/deadlock.go` |
| Distributed Transaction | Two-Phase Commit        | `internal/transaction/twophase.go` |
| Failure Recovery        | Raft Re-election        | `internal/raft/raft.go`         |
