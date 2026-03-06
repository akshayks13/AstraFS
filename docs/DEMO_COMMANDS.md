# AstraFS — 3-Node Local Demo

> All 3 nodes run on a **single machine** using different ports (8001, 8002, 8003).

## Build

```bash
go build -o astrafs ./cmd/node/main.go
go build -o astrafs-cli ./cmd/cli/main.go
```

## Start Cluster (3 Terminals)

```bash
# Terminal 1
./scripts/start.sh 1

# Terminal 2
./scripts/start.sh 2

# Terminal 3
./scripts/start.sh 3
```

> **Raft Leader Election:** One node becomes leader, others vote for it.

---

## Upload & Download

```bash
echo "Hello from AstraFS" > /tmp/test.txt
curl -X POST -F 'file=@/tmp/test.txt' http://localhost:8001/upload
```

Download from any node:
```bash
curl http://localhost:8001/download/test.txt
curl http://localhost:8002/download/test.txt
curl http://localhost:8003/download/test.txt
```

> **Quorum Replication** + **Raft Log Replication**

---

## Distributed Locking

```bash
# Node 2 locks the file
curl -X POST http://localhost:8002/lock/test.txt

# Node 3 tries to lock — BLOCKED
curl -X POST http://localhost:8003/lock/test.txt

# Node 2 unlocks
curl -X POST http://localhost:8002/unlock/test.txt

# Now Node 3 can lock
curl -X POST http://localhost:8003/lock/test.txt
curl -X POST http://localhost:8003/unlock/test.txt
```

> **Ricart-Agrawala** — Only one node holds the lock at a time.

---

## Quorum Under Failure

Stop Node 3 (`Ctrl+C` in Terminal 3), then upload:

```bash
echo "Uploaded with 2 nodes" > /tmp/fault.txt
curl -X POST -F 'file=@/tmp/fault.txt' http://localhost:8001/upload
```

Upload **succeeds**. Check metadata — `locations` only shows Node 1 and Node 2:
```bash
curl -s http://localhost:8001/file/fault.txt | python3 -m json.tool
```

> **Quorum Under Failure** — Upload works despite 1 node being down.

---

## Leader Failover

Stop Node 1 (`Ctrl+C`). Watch Node 2 become the new leader:
```
[Raft 2] Became leader for term 2
```

Verify data is intact:
```bash
curl http://localhost:8002/files
curl http://localhost:8002/download/test.txt
```

> **Raft Failover** — New leader elected, all data intact.

---

## Rejoin

Restart stopped nodes:
```bash
./scripts/start.sh 1
./scripts/start.sh 3
```

Verify all have same data:
```bash
curl http://localhost:8001/files
curl http://localhost:8002/files
curl http://localhost:8003/files
```

> **Raft Log Catch-up** — Rejoined nodes sync automatically.

---

## Deadlock Detection

```bash
# Upload two files
echo "A" > /tmp/a.txt && echo "B" > /tmp/b.txt
curl -X POST -F 'file=@/tmp/a.txt' http://localhost:8001/upload
curl -X POST -F 'file=@/tmp/b.txt' http://localhost:8001/upload

# Create circular lock dependency
curl -X POST http://localhost:8002/lock/a.txt
curl -X POST http://localhost:8003/lock/b.txt
curl -X POST http://localhost:8002/lock/b.txt   # waits
curl -X POST http://localhost:8003/lock/a.txt   # deadlock!

# Cleanup
curl -X POST http://localhost:8002/unlock/a.txt
curl -X POST http://localhost:8003/unlock/b.txt
```

> **Wait-For Graph + DFS** — Deadlock detected and broken automatically.

---

## Delete

```bash
curl -X DELETE http://localhost:8001/file/test.txt
```
