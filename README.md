# Distributed Key-Value Store with Raft Consensus

A fault-tolerant, strongly-consistent key-value store built on the Raft consensus algorithm in Go. The implementation covers leader election, log replication, commit tracking, and state-machine application.

## How to Build

```bash
go build -o raft-kv ./cmd/node
```

Or build all packages:

```bash
go build ./...
```

## Starting a Cluster

Each node needs a unique ID, a listen address, and the addresses of its peers.

**Terminal 1 — node 1:**
```bash
./raft-kv -id node1 -addr localhost:8001 -peers localhost:8002,localhost:8003
```

**Terminal 2 — node 2:**
```bash
./raft-kv -id node2 -addr localhost:8002 -peers localhost:8001,localhost:8003
```

**Terminal 3 — node 3:**
```bash
./raft-kv -id node3 -addr localhost:8003 -peers localhost:8001,localhost:8002
```

Within ~300 ms one node will win the election and become leader.

## Reading and Writing

**Write a key (must be sent to the leader):**
```bash
curl -s -X POST http://localhost:8001/kv/set \
  -H 'Content-Type: application/json' \
  -d '{"key":"foo","value":"bar"}'
```

**Read a key (can be sent to any node):**
```bash
curl -s "http://localhost:8001/kv/get?key=foo"
```

**Delete a key:**
```bash
curl -s -X POST http://localhost:8001/kv/delete \
  -H 'Content-Type: application/json' \
  -d '{"key":"foo"}'
```

**Check node state:**
```bash
curl -s http://localhost:8001/state
# {"id":"node1","state":"leader","term":1}
```

## Raft Implementation

### Leader Election
- Every node starts as a **Follower** with a randomised election timeout (150–300 ms).
- If no heartbeat arrives before the timeout, the node transitions to **Candidate**, increments its term, votes for itself, and sends `RequestVote` RPCs to all peers.
- A candidate that receives a majority of votes transitions to **Leader**.
- Election timeouts are randomised per reset to avoid repeated split-vote scenarios.

### Log Replication
- Only the **Leader** accepts writes via `/kv/set` and `/kv/delete`.
- New log entries are appended locally and then broadcast to followers via `AppendEntries` RPCs (sent every 50 ms as heartbeats or immediately after a write).
- An entry is **committed** once a majority of nodes have appended it.
- The leader advances `commitIndex` and notifies the state machine via `applyCh`.

### Consistency
- Reads from followers may see slightly stale data (applied state lags commits by one apply cycle).
- The `commitIndex` is piggybacked on heartbeats so followers catch up quickly.

### Concurrency Safety
- All Raft state is protected by a single `sync.Mutex`.
- The mutex is **released before sending to `applyCh`** to prevent deadlock when the apply channel is full during high write volume.

## Category Assignment / Unknown Merchants
N/A — this is a distributed systems project.

## Error Handling
- Missing or empty `-id` / `-addr` flags → usage message + exit 1.
- Unknown peer addresses → the RPC returns an error and the node retries on the next heartbeat interval.
- Leader failure → remaining nodes detect the missing heartbeat, trigger a new election, and resume writes within one election timeout.
