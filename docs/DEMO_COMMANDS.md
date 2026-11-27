# AstraFS Three-Node Local Demo

Run three nodes on one computer using ports 8001, 8002 and 8003. See the [three-machine demo](DEMO_MULTI_SYSTEM.md) for a LAN setup.

## Setup

Run the launcher from the AstraFS repository root using Go 1.24.3 or later. It builds the node from source. To use the interactive CLI, build it separately.

```bash
go build -o astrafs-cli ./cmd/cli
```

## Start the Cluster

Run one command in each of three terminals. The launcher stores chunks in `./data/node1`, `./data/node2` and `./data/node3`.

```bash
# Terminal 1
./scripts/start.sh 1 8001 localhost
# Terminal 2
./scripts/start.sh 2 8002 localhost
# Terminal 3
./scripts/start.sh 3 8003 localhost
```

Wait until one node reports `LEADER` and the other two report the same leader ID.

```bash
curl -fsS 'http://localhost:8001/status?format=text'
curl -fsS 'http://localhost:8002/status?format=text'
curl -fsS 'http://localhost:8003/status?format=text'
```

## Upload and Download

Upload from Node 1’s endpoint, then download from each node. A follower forwards uploads to the leader.

```bash
echo "Hello from AstraFS" > /tmp/test.txt
curl -fsS -F 'file=@/tmp/test.txt' http://localhost:8001/upload

curl -fsS http://localhost:8001/download/test.txt
curl -fsS http://localhost:8002/download/test.txt
curl -fsS http://localhost:8003/download/test.txt
```

If a follower briefly returns HTTP 404 after the upload, retry once it has applied the metadata.

## Distributed Locking

In a client terminal, acquire a lock through Node 1.

```bash
curl -fsS -X POST http://localhost:8001/lock/test.txt
```

In a second terminal, try to lock the same file through Node 2. This request waits while Node 1 holds the lock.

```bash
curl -i -X POST http://localhost:8002/lock/test.txt
```

Return to the first terminal and unlock through Node 1. If the waiting request has timed out, retry it. After the second terminal reports success, unlock through Node 2.

```bash
curl -fsS -X POST http://localhost:8001/unlock/test.txt
# Run after the waiting lock request succeeds.
curl -fsS -X POST http://localhost:8002/unlock/test.txt
```

After unlocking, edit the file through any node.

```bash
curl -fsS -X PUT --data 'Updated after unlocking' http://localhost:8001/file/test.txt
```

## Quorum with One Node Offline

Use `/status` to identify a follower and stop it with Ctrl+C. Use the address of a running node for `NODE` below. The example uses Node 1.

```bash
NODE=localhost:8001
echo "Uploaded with two nodes online" > /tmp/fault.txt
curl -fsS -F 'file=@/tmp/fault.txt' "http://$NODE/upload"
curl -fsS "http://$NODE/file/fault.txt/info"
```

Each chunk’s `locations` should list the two running nodes. If the info request goes to the surviving follower, give it time to apply the upload metadata.

## Leader Failover and Rejoin

1. Restart the follower you stopped using its command from [Start the Cluster](#start-the-cluster).
2. Wait until all three nodes are healthy and list `fault.txt`. The restarted node can retrieve its chunks from a node that has them.
3. Use `/status` to identify the current leader and stop it with Ctrl+C.
4. Check `/status` on both surviving nodes until one reports `LEADER`. Set `NODE` to a surviving node and repeat the read.

```bash
curl -fsS "http://$NODE/files"
curl -fsS "http://$NODE/download/test.txt"
```

Restart the stopped leader with the same startup command and data directory. A full cluster restart also preserves committed files if each node keeps its data directory.

## Deadlock Detection

Wait for all three nodes to report the same leader ID. Create two files and acquire one lock through each of two nodes.

```bash
echo A > /tmp/a.txt
echo B > /tmp/b.txt
curl -fsS -F 'file=@/tmp/a.txt' http://localhost:8001/upload
curl -fsS -F 'file=@/tmp/b.txt' http://localhost:8001/upload
curl -fsS -X POST http://localhost:8001/lock/a.txt
curl -fsS -X POST http://localhost:8002/lock/b.txt
```

Run these two requests in separate terminals, starting with the first one. Run the second request before the first request times out.

```bash
# Terminal 1
curl -i -X POST http://localhost:8001/lock/b.txt
# Terminal 2
curl -i -X POST http://localhost:8002/lock/a.txt
```

The detector aborts Node 2’s pending request because it has the higher ID. Node 2 still holds `b.txt`. Release that lock from a third terminal so Node 1 can acquire it. Once Terminal 1 reports success, release both Node 1 locks.

```bash
curl -fsS -X POST http://localhost:8002/unlock/b.txt
# Run after Terminal 1 reports success.
curl -fsS -X POST http://localhost:8001/unlock/b.txt
curl -fsS -X POST http://localhost:8001/unlock/a.txt
```

## Delete

```bash
curl -fsS -X DELETE http://localhost:8001/delete/test.txt
```

## Interactive CLI

```bash
./astrafs-cli localhost:8001
./astrafs-cli localhost:8002
```
