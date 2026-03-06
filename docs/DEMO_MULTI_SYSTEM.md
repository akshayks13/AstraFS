# AstraFS — Multi-Machine Demo (3 Separate Computers)

> Run AstraFS across **3 computers** on the same network.

![Multi-System Architecture Diagram](./images/multi_system_diagram.png)

## Setup

### Find each machine's IP

```bash
# Mac
ipconfig getifaddr en0

# Linux
hostname -I | awk '{print $1}'
```

Example IPs (replace with your actual IPs):

| Machine | IP Address |
|---------|------------|
| PC 1 | `192.168.1.10` |
| PC 2 | `192.168.1.20` |
| PC 3 | `192.168.1.30` |

### Build (on all 3 machines)

```bash
go build -o astrafs ./cmd/node/main.go
go build -o astrafs-cli ./cmd/cli/main.go
```

---

## Start Cluster

**PC 1:**
```bash
./astrafs --id=1 --host=192.168.1.10 --port=8001 \
  --peers=192.168.1.20:8001,192.168.1.30:8001 
```

**PC 2:**
```bash
./astrafs --id=2 --host=192.168.1.20 --port=8001 \
  --peers=192.168.1.10:8001,192.168.1.30:8001 
```

**PC 3:**
```bash
./astrafs --id=3 --host=192.168.1.30 --port=8001 \
  --peers=192.168.1.10:8001,192.168.1.20:8001 
```

> **Raft Leader Election:** One node becomes leader, others vote for it.

---

## Upload & Download

**PC 1** uploads:
```bash
echo "Hello from AstraFS" > /tmp/test.txt
curl -X POST -F 'file=@/tmp/test.txt' http://192.168.1.10:8001/upload
```

**PC 2** and **PC 3** download:
```bash
curl http://192.168.1.20:8002/download/test.txt
curl http://192.168.1.30:8003/download/test.txt
```

> **Quorum Replication** — File replicated across all 3 machines.

---

## Distributed Locking

```bash
# PC 1 locks the file
curl -X POST http://192.168.1.10:8001/lock/test.txt

# PC 2 tries — timeout
curl -X POST http://192.168.1.20:8002/lock/test.txt

# PC 1 edits while locked
curl -X PUT http://192.168.1.10:8001/file/test.txt \
  -H "Content-Type: text/plain" -d "Updated while locked"

# PC 1 unlocks
curl -X POST http://192.168.1.10:8001/unlock/test.txt

# Now PC 2 can lock
curl -X POST http://192.168.1.20:8002/lock/test.txt
curl -X POST http://192.168.1.20:8002/unlock/test.txt
```

> **Ricart-Agrawala** — Only one machine holds the lock at a time.

---

## Quorum Under Failure

Stop PC 3 (`Ctrl+C`), then upload from PC 1:

```bash
echo "Uploaded with 2 nodes" > /tmp/fault.txt
curl -X POST -F 'file=@/tmp/fault.txt' http://192.168.1.10:8001/upload
```

Upload **succeeds**. Metadata only shows PC 1 and PC 2:
```bash
curl -s http://192.168.1.10:8001/file/fault.txt | python3 -m json.tool
```

PC 2 can download:
```bash
curl http://192.168.1.20:8002/download/fault.txt
```

> **Quorum Under Failure** — Upload works despite 1 machine being down.

---

## Leader Failover

Stop the leader machine (`Ctrl+C`). The remaining node elects a new leader:
```
[Raft 2] Became leader for term 2
```

Verify data is intact:
```bash
curl http://192.168.1.20:8002/files
curl http://192.168.1.20:8002/download/test.txt
```

> **Raft Failover** — Cluster survives leader crash.

---

## Rejoin

Restart stopped machine with the same command from "Start Cluster" above.

Verify all 3 have same data:
```bash
curl http://192.168.1.10:8001/files
curl http://192.168.1.20:8002/files
curl http://192.168.1.30:8003/files
```

> **Raft Log Catch-up** — Rejoined node syncs automatically.

---

## Deadlock Detection

```bash
# Upload two files from PC 1
echo "A" > /tmp/a.txt && echo "B" > /tmp/b.txt
curl -X POST -F 'file=@/tmp/a.txt' http://192.168.1.10:8001/upload
curl -X POST -F 'file=@/tmp/b.txt' http://192.168.1.10:8001/upload

# Create circular lock dependency
curl -X POST http://192.168.1.10:8001/lock/a.txt     # PC 1 locks a.txt
curl -X POST http://192.168.1.20:8002/lock/b.txt     # PC 2 locks b.txt

# Terminal 1 (Hangs)
curl -X POST http://192.168.1.10:8001/lock/b.txt     # PC 1 wants b.txt — waits

# Terminal 2 (Hangs, then WFG aborts)
curl -X POST http://192.168.1.20:8002/lock/a.txt     # PC 2 wants a.txt — deadlock!

# Cleanup (Node 2's request was aborted, so we only need to unlock Node 1's hold on a.txt and Node 2's hold on b.txt)
curl -X POST http://192.168.1.10:8001/unlock/a.txt
curl -X POST http://192.168.1.20:8002/unlock/b.txt
```

> **Wait-For Graph + DFS** — Deadlock detected and broken automatically.

---

## Using the Interactive CLI (Optional)

Instead of using `curl`, you can use the interactive CLI from any machine:

```bash
# Connect to PC 1
./astrafs-cli 192.168.1.10:8001

# Connect to PC 2
./astrafs-cli 192.168.1.20:8002
```

> The CLI connects over the network — you can control Friend 2's node directly from PC 1 just by using their IP!

---

## Troubleshooting

| Problem | Fix |
|---------|-----|
| `connection refused` | Allow port in firewall: `sudo ufw allow 8001` (Linux) or System Preferences → Firewall (Mac) |
| Nodes can't connect | Ensure all machines are on the **same Wi-Fi/LAN** |
| IP changed | Re-run `ipconfig getifaddr en0` |
