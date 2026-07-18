# raft-replicated-ledger

**A from-scratch, crash-fault-tolerant Raft consensus engine that orders a hash-chained replicated ledger - leader election, log replication, and the safety rules, all verifiable in one process.**

## What this is

This is an educational, single-process implementation of the [Raft](https://raft.github.io/) consensus algorithm - the crash-fault-tolerant protocol that keeps a *replicated log* identical across a cluster of machines even when nodes crash and recover. Raft is the ordering layer underneath many distributed systems (etcd, Consul, CockroachDB, TiKV) and it is the classic answer to the "how do a set of replicas agree on one ordered log?" problem that also sits at the heart of permissioned blockchains and distributed ledgers. Here the state machine that the agreed-upon log drives is a tiny account **ledger**, and each log entry is linked into a SHA-256 **hash chain** so the replicated log is also tamper-evident, like a mini blockchain.

Raft tolerates crash faults (nodes stopping), not Byzantine faults (nodes lying) - so this is a *crash-fault-tolerant* ordering service, not a BFT chain. That distinction is called out on purpose below.

## How it works

Every node is one of `follower`, `candidate`, or `leader`, and progresses through numbered **terms**. The whole protocol is driven by two RPCs (Raft paper, Figure 2):

**1. Leader election.** Followers expect regular heartbeats from a leader. Each follower runs a *randomized* election timeout; if it elapses with no heartbeat, the follower becomes a candidate, increments `currentTerm`, votes for itself, and sends `RequestVote` RPCs. A voter grants its (single, per-term) vote only if the candidate's term is current and the candidate's log is **at least as up-to-date** as its own - compare `lastLogTerm`, and on a tie the longer log wins (Section 5.4.1). A candidate that collects votes from a **majority** becomes leader. Randomized timeouts make split votes rare and self-healing.

**2. Log replication.** Clients send commands to the leader, which appends them to its log and replicates them with `AppendEntries` RPCs carrying `(prevLogIndex, prevLogTerm)`. A follower rejects the RPC unless its log already contains a matching entry at `prevLogIndex` - the **Log Matching** property. On rejection the leader decrements `nextIndex` for that follower and retries, walking backward until the logs agree, then overwriting any conflicting suffix. This is what lets a stale or divergent node **repair** its log after rejoining.

**3. Commit + safety.** The leader advances `commitIndex` to the highest index `N` such that a majority of `matchIndex[i] >= N` **and** `log[N].term == currentTerm`. That current-term restriction is the **Figure 8** safety rule: a leader never commits an entry from a previous term by replica-count alone. Followers learn the commit index via `leaderCommit` and apply committed entries to their ledger in order. Because every replica applies the same committed prefix in the same order, all ledgers converge (State Machine Safety).

**Hash chain.** Each entry stores `h_i = SHA256(h_{i-1} || term || command)`, chained from a fixed genesis hash. Altering any committed command changes every following hash, so `verify_chain` rejects a tampered log and all replicas can be checked to share one chain head.

The whole thing runs deterministically over a **simulated network**: time advances in integer ticks, messages take one tick to travel, and a crashed node simply stops ticking and drops its messages. No sockets, no wall-clock flakiness - the same scenario reproduces every run.

## Features

- Full **leader election**: terms, single-vote-per-term, randomized timeouts, majority quorum, and up-to-date-log voting restriction.
- Full **log replication**: `AppendEntries` with `prevLogIndex`/`prevLogTerm` consistency check, `nextIndex` back-off, and conflicting-suffix truncation (log repair).
- Correct **commit rule** including the Figure 8 current-term restriction, plus per-replica state-machine application.
- **Crash + recovery** fault injection: kill the leader, watch a re-election, recover the old leader and watch it catch up.
- A **replicated ledger** state machine (`MINT` / `XFER`) with overdraft protection - a concrete, checkable payload.
- **Hash-chained log** (SHA-256) for tamper-evidence and a one-shot convergence check via chain heads.
- **Deterministic simulation** (seeded) so elections, crashes and convergence are fully reproducible.
- A `--demo` scenario and a **32-assertion** self-contained test suite (no pytest required).

## Tech stack

- **Python 3.8+**, standard library only (`hashlib`, `dataclasses`, `random`).
- No third-party dependencies. `random` is used **only** for election-timeout jitter (timing, not security); any real key/nonce material would use `secrets` / `os.urandom` - noted in the code.

## Installation

```bash
git clone https://github.com/arpitgupta369/raft-replicated-ledger.git
cd raft-replicated-ledger
python --version          # need 3.8+
# no dependencies to install - standard library only
```

## Usage

Run the end-to-end demo (elect a leader, replicate, crash the leader, re-elect, recover, converge):

```bash
python demo.py --demo
```

Expected output:

```text
====================================================================
Raft-replicated ledger : leader election + log replication demo
====================================================================

[1] First election
    -> node 1 elected leader for term 1

[2] Client submits transactions to the leader:
    submit MINT alice 100     accepted=True
    submit MINT bob 50        accepted=True
    submit XFER alice bob 30  accepted=True

    cluster state after replication:
  node 0: FOLLOWER  term=1 commit=3 loglen=3 head=6c09794492
  node 1: LEADER    term=1 commit=3 loglen=3 head=6c09794492
  node 2: FOLLOWER  term=1 commit=3 loglen=3 head=6c09794492
  node 3: FOLLOWER  term=1 commit=3 loglen=3 head=6c09794492
  node 4: FOLLOWER  term=1 commit=3 loglen=3 head=6c09794492

[3] Crashing the leader (node 1) ...
    -> node 2 elected NEW leader for term 2

[4] Client submits more transactions to the new leader:
    submit MINT carol 200     accepted=True
    submit XFER carol alice 75 accepted=True

[5] Recovering old leader (node 1); it rejoins as a follower and repairs its log ...

    cluster state after recovery:
  node 0: FOLLOWER  term=2 commit=5 loglen=5 head=621772f84a
  node 1: FOLLOWER  term=2 commit=5 loglen=5 head=621772f84a
  node 2: LEADER    term=2 commit=5 loglen=5 head=621772f84a
  node 3: FOLLOWER  term=2 commit=5 loglen=5 head=621772f84a
  node 4: FOLLOWER  term=2 commit=5 loglen=5 head=621772f84a

[6] Convergence check
    node 0: committed=5 chain_ok=True converged=True
    node 1: committed=5 chain_ok=True converged=True
    node 2: committed=5 chain_ok=True converged=True
    node 3: committed=5 chain_ok=True converged=True
    node 4: committed=5 chain_ok=True converged=True

    committed ledger log (agreed by all):
       1. MINT alice 100
       2. MINT bob 50
       3. XFER alice bob 30
       4. MINT carol 200
       5. XFER carol alice 75

    final ledger state (replicated state machine):
      {'alice': 145, 'bob': 80, 'carol': 125}
    committed chain head: 621772f84acc4d292915e7ee...

[7] Safety assertions
    Election Safety (<=1 leader/term): True
    Logs converged + hash chains valid: True

RESULT: PASS - all replicas agree.
```

Run the test suite:

```bash
python test_raft.py
# ...
# 32 passed, 0 failed
```

## Project structure

```text
raft-replicated-ledger/
├── raft.py           # RaftNode state machine: election, replication, commit, hash chain, ledger
├── cluster.py        # Deterministic simulated network that drives the nodes (ticks, crash/recover)
├── demo.py           # --demo scenario: elect, replicate, crash, re-elect, recover, converge
├── test_raft.py      # 32-assertion correctness suite (runs with plain `python`)
├── requirements.txt  # (empty - standard library only)
├── README.md
├── LICENSE           # MIT
└── .gitignore
```

## Security / Educational disclaimer

**This is an educational / reference implementation. It is NOT audited, NOT constant-time, and NOT suitable for production or for real funds.** It runs over a *simulated, in-process network* with logical ticks rather than real sockets and clocks; there is no persistence to stable storage, no snapshotting/log compaction, no membership changes, no client de-duplication, and no network encryption or authentication. Raft tolerates **crash faults only** - a malicious (Byzantine) node that lies about its term or log can violate these guarantees, so this is **not** a Byzantine-fault-tolerant blockchain. The SHA-256 hash chain provides tamper-evidence for teaching, not a security guarantee against a colluding majority. Parameters (5 nodes, small tick timeouts) are chosen for clarity. Use it to learn how Raft consensus and replicated logs work - not to secure anything real.

---

Built by **Arpit Gupta** - [GitHub](https://github.com/arpitgupta369) . [LinkedIn](https://linkedin.com/in/arpit-gupta-060b302a7/)
