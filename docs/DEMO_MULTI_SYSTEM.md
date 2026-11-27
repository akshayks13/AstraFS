# AstraFS Three-Machine Demo

Run one node on each of three computers on the same trusted LAN. Each machine listens on port 8001.

<p align="center">
  <img src="images/multi_system_diagram.png" alt="Three computers on one LAN, each running an AstraFS node on port 8001" width="820">
</p>

## Setup

Find the LAN IP on each machine. Replace the sample IPs in the commands with those addresses.

```bash
# macOS
ipconfig getifaddr en0

# Linux
hostname -I | awk '{print $1}'
```

Build on all three computers from the AstraFS repository root using Go 1.24.3 or later.

```bash
go build -o astrafs ./cmd/node
go build -o astrafs-cli ./cmd/cli
```

## Start the Cluster

On PC 1, run the following command.

```bash
./astrafs --id=1 --host=192.168.1.10 --port=8001 \
  --peers=192.168.1.20:8001,192.168.1.30:8001
```

On PC 2, run the following command.

```bash
./astrafs --id=2 --host=192.168.1.20 --port=8001 \
  --peers=192.168.1.10:8001,192.168.1.30:8001
```

On PC 3, run the following command.

```bash
./astrafs --id=3 --host=192.168.1.30 --port=8001 \
  --peers=192.168.1.10:8001,192.168.1.20:8001
```

Wait until one node reports `LEADER` and the other two report the same leader ID.

```bash
curl -fsS 'http://192.168.1.10:8001/status?format=text'
curl -fsS 'http://192.168.1.20:8001/status?format=text'
curl -fsS 'http://192.168.1.30:8001/status?format=text'
```

## Upload and Download

Upload from PC 1’s endpoint, then download from each node. A follower forwards uploads to the leader.

```bash
echo "Hello from AstraFS" > /tmp/test.txt
curl -fsS -F 'file=@/tmp/test.txt' http://192.168.1.10:8001/upload

curl -fsS http://192.168.1.10:8001/download/test.txt
curl -fsS http://192.168.1.20:8001/download/test.txt
curl -fsS http://192.168.1.30:8001/download/test.txt
```

If a follower briefly returns HTTP 404 after the upload, retry once it has applied the metadata.

## Distributed Locking

In a client terminal, acquire a lock through PC 1.

```bash
curl -fsS -X POST http://192.168.1.10:8001/lock/test.txt
```

In a second terminal, try to lock the same file through PC 2. This request waits while PC 1 holds the lock.

```bash
curl -i -X POST http://192.168.1.20:8001/lock/test.txt
```

Return to the first terminal and unlock through PC 1. If the waiting request has timed out, retry it. After the second terminal reports success, unlock through PC 2.

```bash
curl -fsS -X POST http://192.168.1.10:8001/unlock/test.txt
# Run after the waiting lock request succeeds.
curl -fsS -X POST http://192.168.1.20:8001/unlock/test.txt
```

After unlocking, edit the file through any node.

```bash
curl -fsS -X PUT --data 'Updated after unlocking' http://192.168.1.10:8001/file/test.txt
```

## Quorum with One Node Offline

Use `/status` to identify a follower and stop it with Ctrl+C. Use the address of a running node for `NODE` below. The example uses PC 1.

```bash
NODE=192.168.1.10:8001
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
curl -fsS -F 'file=@/tmp/a.txt' http://192.168.1.10:8001/upload
curl -fsS -F 'file=@/tmp/b.txt' http://192.168.1.10:8001/upload
curl -fsS -X POST http://192.168.1.10:8001/lock/a.txt
curl -fsS -X POST http://192.168.1.20:8001/lock/b.txt
```

Run these two requests in separate terminals, starting with the first one. Run the second request before the first request times out.

```bash
# Terminal 1
curl -i -X POST http://192.168.1.10:8001/lock/b.txt
# Terminal 2
curl -i -X POST http://192.168.1.20:8001/lock/a.txt
```

The detector aborts Node 2’s pending request because it has the higher ID. Node 2 still holds `b.txt`. Release that lock from a third terminal so Node 1 can acquire it. Once Terminal 1 reports success, release both Node 1 locks.

```bash
curl -fsS -X POST http://192.168.1.20:8001/unlock/b.txt
# Run after Terminal 1 reports success.
curl -fsS -X POST http://192.168.1.10:8001/unlock/b.txt
curl -fsS -X POST http://192.168.1.10:8001/unlock/a.txt
```

## Delete

```bash
curl -fsS -X DELETE http://192.168.1.10:8001/delete/test.txt
```

## Interactive CLI

```bash
./astrafs-cli 192.168.1.10:8001
./astrafs-cli 192.168.1.20:8001
```

## Troubleshooting

| Symptom | Check |
|---------|-------|
| Connection refused | Confirm the server is running and listening on port 8001. Allow inbound TCP 8001 on the demo LAN if the host firewall blocks it. |
| Nodes cannot reach one another | Confirm each address is reachable from the other computers and appears in their `--peers` lists. |
| An IP address changed | Find the machine’s LAN IP again and update the startup commands. |
