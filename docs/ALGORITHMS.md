# AstraFS Distributed Algorithms

AstraFS uses Raft for metadata, Ricart–Agrawala for explicit file locks, a wait-for graph for deadlock detection, and quorum-based replication for chunk data. See the [README](../README.md) for setup and API examples.

## Architecture Overview

<p align="center">
  <img src="images/architecture.png" alt="Clients reach any node’s HTTP API. Separate paths show locking, chunk replication and Raft metadata across the cluster." width="900">
</p>

Each node exposes an HTTP API. The API forwards upload, edit and delete to the leader. Reads use the contacted node’s applied metadata. Lock and unlock requests run on the contacted node, which sends metadata changes to the leader for replication.

## Raft Consensus

<p align="center">
  <img src="images/raft.png" alt="Raft leader election, log replication and heartbeats" width="820">
</p>

- **Leader election.** A follower starts an election when it stops receiving heartbeats. It votes for itself and requests votes from its peers. A candidate needs a majority of configured nodes to win.
- **Log replication.** The leader appends metadata commands to its log and sends them to followers through `AppendEntries`. When a majority durably stores an entry from the current term, the leader can advance the commit index. Each node applies committed commands to its local state machine.
- **Heartbeats and catch-up.** The leader periodically sends `AppendEntries`, even when there are no new entries. A returning node can catch up from a running leader that still holds the log.

| Parameter | AstraFS setting |
|-----------|-----------------|
| Election timeout | Randomized from 300 to 599 ms |
| Heartbeat interval | 200 ms |
| Majority | `floor(N / 2) + 1` for `N` configured nodes, including the leader |

The election timeout determines when a follower starts an election. Election duration also depends on the votes and replies it receives. Each node saves the current term, vote, log and commit index in `raft-state.json` inside its data directory. On restart it replays committed entries and then catches up with the elected leader.

Implementation lives in [`internal/raft`](../internal/raft).

## Ricart–Agrawala Mutual Exclusion

<p align="center">
  <img src="images/ricart_agrawala.png" alt="A lock requester collects replies from its peers using Lamport ordering" width="760">
</p>

1. The receiving node increments its Lamport clock and sends its lock request to each peer.
2. A peer grants the request unless it holds the lock or has a pending request with higher priority. Lower timestamps have priority. If timestamps match, the lower node ID wins.
3. The requester counts one grant per peer for that request ID. If a peer is unreachable or supplies an invalid reply, acquisition fails.
4. The node reserves the lock until Raft commits it. Raft checks the current lock state when applying each command. On unlock, the owner commits the release and its node sends deferred replies when it applies the update.

For example, if Node 1 and Node 3 both request `report.pdf` at timestamps 5 and 7 respectively, Node 3 grants Node 1’s request. Node 1 defers its reply to Node 3 until it releases the lock.

Upload, edit and delete check the lock recorded in metadata. Acquiring or releasing the lock takes a separate API call.

Implementation lives in [`internal/lock`](../internal/lock).

## Wait-For Graph and Deadlock Detection

<p align="center">
  <img src="images/waitfor_graph.png" alt="Two nodes form a cycle by waiting for files held by each other" width="760">
</p>

If Node 1 holds `a.txt` and requests `b.txt` from Node 2, the leader records an edge from Node 1 to Node 2. If Node 2 then requests `a.txt`, the reverse edge makes a cycle.

Depth-first search checks the graph every two seconds. On a cycle, the detector selects the node with the highest ID, removes its graph edges, and sends it an abort signal. The abort cancels the node’s pending lock requests. Its held locks remain in place, so the node must explicitly unlock the contested file before the other requester can proceed.

Implementation lives in [`internal/deadlock`](../internal/deadlock).

## Quorum-Based Chunk Replication

<p align="center">
  <img src="images/quorum_replication.png" alt="The leader and one peer confirm a two-of-three chunk quorum while the third peer fails" width="760">
</p>

The leader first writes the chunk locally. The replication factor determines how many copies to attempt, including the leader. A replication factor of three in a healthy three-node cluster targets the leader and both peers.

1. **Prepare.** Selected peers try to write the chunk to temporary storage and return a vote.
2. **Commit.** Once a majority has prepared, the coordinator asks prepared peers to commit the chunk and asks other peers to discard staged data. Only a peer that confirms durable commit counts toward the final quorum.

In a three-node example, a durable local copy and one confirmed peer commit reach quorum. The leader records only confirmed chunk locations. If any chunk falls short of quorum, the handler returns HTTP 503 before proposing file metadata. Once a chunk has a confirmed quorum, the leader gives other replicas 200 ms to finish. Slow replicas do not hold up the write until their individual RPC deadlines. Raft then uses a separate majority for the metadata itself.

Implementation lives in [`internal/transaction`](../internal/transaction).

## Upload Workflow

<p align="center">
  <img src="images/combined_workflow.png" alt="The leader checks for a lock, confirms chunk replication, and waits for Raft to commit the file metadata" width="820">
</p>

The leader checks the file’s recorded lock, splits the uploaded bytes, and writes the new chunks under IDs derived from their contents and position in the file. It confirms a storage quorum for every chunk before proposing the metadata. The API reports success after Raft commits and applies the command. If the commit outcome is uncertain, the API returns HTTP 503 and the client can check the current file state before retrying.

The [local demo](DEMO_COMMANDS.md) walks through replication, failover, and a two-file deadlock.
