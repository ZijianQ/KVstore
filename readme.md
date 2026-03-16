# Distributed Key-Value Store with Paxos Leader Election and Two-Phase Commit (Java RMI)

## Overview

This project implements a fault-tolerant, replicated key-value store across 5 distributed nodes using Java RMI. Write operations (PUT and DELETE) achieve strong consistency through a Two-Phase Commit (2PC) protocol coordinated by a Paxos-elected leader. Read operations (GET) are served locally from each replica. The system tolerates node failures via re-election and supports concurrent client load testing with throughput and latency metrics.

## Architecture

```
Client
  │
  ▼
Any Replica Node (1–5)
  │  if not leader → forward to leader
  ▼
Leader Node  ◄── elected by Paxos consensus
  │
  ├── Phase 1: twoPC_Prepare ──► All 5 replicas (lock key, vote YES/NO)
  │
  └── Phase 2: twoPC_Commit  ──► All 5 replicas (apply write, release lock)
          or   twoPC_Abort   ──► All 5 replicas (discard, release lock)
```

**Paxos Leader Election** — On startup, all servers run Paxos to elect one node as the 2PC coordinator. Each server proposes itself with a unique proposal ID (`round × 10 + serverId`). The first to collect a majority of promises and acceptances becomes the leader. If the leader fails, any node can trigger a new election round.

**Two-Phase Commit** — Every PUT/DELETE is driven by the leader:
- Phase 1 (Prepare): lock the target key on every replica and collect YES/NO votes.
- Phase 2 (Commit): if all votes are YES, apply the write on every replica; otherwise send Abort to release all locks.

## Features

- Replicated key-value store across 5 nodes using Java RMI
- Two-Phase Commit for strong consistency on PUT and DELETE
- Paxos consensus for fault-tolerant leader election
- Automatic request forwarding from non-leader replicas to the leader
- Leader re-election on coordinator failure
- Concurrent load testing with throughput (ops/sec) and latency metrics

## File Structure

| File | Role |
|---|---|
| `KVStoreInterface.java` | RMI remote interface: client ops + 2PC participant methods + Paxos election methods |
| `KeyValueStoreImpl.java` | Core node: local KV store, Paxos acceptor, 2PC participant, coordinator if elected |
| `PaxosLeaderElector.java` | Paxos proposer + acceptor for leader election |
| `TwoPhaseCommitCoordinator.java` | 2PC coordinator: drives Prepare → Commit/Abort across all replicas |
| `KVServerRMI.java` | Server entry point: binds RMI, connects to peers, triggers Paxos election |
| `KVClientRMI.java` | Interactive client (PUT / GET / DELETE) |
| `KVClientFrogTest.java` | Structured functional test with frog-themed keys |
| `KVClientLoadTester.java` | Concurrent load tester: 10 threads × 100 ops, prints throughput and latency |
| `PaxosProposer.java` | Legacy reference implementation (superseded by PaxosLeaderElector) |
| `PaxosAcceptor.java` | Legacy reference implementation |
| `PaxosLearner.java` | Legacy reference implementation |

## How to Compile

```bash
javac *.java
```

## How to Run

### Start 5 server nodes (separate terminals)

```bash
java KVServerRMI 1 1099
java KVServerRMI 2 1100
java KVServerRMI 3 1101
java KVServerRMI 4 1102
java KVServerRMI 5 1103
```

Each server waits up to 10 seconds for its peers, then runs Paxos election. The winner prints `*** ELECTED LEADER ***`; others print the leader’s ID.

### Run clients (after all servers are ready)

**1. Interactive client**
```bash
java KVClientRMI <serverId>   # e.g. java KVClientRMI 1
```
Supported commands: `PUT <key> <value>` | `GET <key>` | `DELETE <key>` | `EXIT`

**2. Structured test**
```bash
java KVClientFrogTest
```
Executes 5 PUTs, 5 GETs, 5 DELETEs, and 5 GETs-after-delete against random replicas, demonstrating full 2PC replication.

**3. Concurrent load test**
```bash
java KVClientLoadTester
```
Spawns 10 concurrent threads, each performing 100 random operations (1000 total). Prints a summary at the end:
```
Total time      : X.XX s
Total ops       : 1000
Successful      : ...
Throughput      : X.X ops/sec
Avg latency     : X.X ms
Min / Max       : X ms / X ms
```

## Protocol Details

### Paxos Leader Election

1. Server proposes itself with `proposalId = round × 10 + serverId`.
2. Sends `leaderElect_Prepare(proposalId)` to all 5 nodes.
3. If majority respond YES → sends `leaderElect_Accept(proposalId, candidateId)`.
4. If majority accept → server is elected; initialises `TwoPhaseCommitCoordinator`.

### Two-Phase Commit (PUT / DELETE)

| Step | Message | Participant action |
|---|---|---|
| Phase 1 | `twoPC_Prepare(txnId, key, value, isDelete)` | Lock key, store pending txn, return YES |
| Phase 2a | `twoPC_Commit(txnId)` | Apply write, release lock |
| Phase 2b | `twoPC_Abort(txnId)` | Discard pending txn, release lock |

A transaction is committed only when **all** participants vote YES. If any participant is unreachable or votes NO, the coordinator sends Abort to all.

## Notes for Cluster Deployment

- Each node must run on a unique host/port combination.
- Update the `BASE_PORT` constant and hostname in `KVServerRMI.java` for non-localhost deployments.
- Ensure firewall rules allow RMI traffic on the chosen ports.
- Majority for 5 nodes = 3; the cluster tolerates up to 2 simultaneous failures.
