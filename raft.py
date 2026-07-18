"""
raft.py - A single-process, deterministic implementation of the Raft
crash-fault-tolerant consensus algorithm ordering a replicated ledger.

This module contains the RaftNode state machine (leader election, log
replication, commit rules, safety) plus a small hash-chained "ledger" as the
replicated state machine that committed entries are applied to.

References: Ongaro & Ousterhout, "In Search of an Understandable Consensus
Algorithm (Extended Version)" (the Raft paper), Figures 2 and 8.

EDUCATIONAL / REFERENCE CODE. See README for the disclaimer.
"""

import hashlib
from dataclasses import dataclass, field, replace
from typing import List, Optional

# ---------------------------------------------------------------------------
# Roles
# ---------------------------------------------------------------------------
FOLLOWER = "follower"
CANDIDATE = "candidate"
LEADER = "leader"

# Timing parameters, expressed in abstract simulation ticks. The election
# timeout is randomized per node so that split votes resolve quickly. A
# follower must not time out while the leader keeps sending heartbeats, so
# HEARTBEAT_INTERVAL is comfortably smaller than ELECTION_TIMEOUT_MIN.
ELECTION_TIMEOUT_MIN = 6
ELECTION_TIMEOUT_MAX = 12
HEARTBEAT_INTERVAL = 2

# Genesis hash for the log's hash chain. log[0] is a sentinel (index 0).
GENESIS_HASH = hashlib.sha256(b"raft-replicated-ledger-genesis").hexdigest()


# ---------------------------------------------------------------------------
# Log entry + hash chain
# ---------------------------------------------------------------------------
@dataclass
class LogEntry:
    term: int
    command: str
    entry_hash: str


def compute_entry_hash(prev_hash: str, term: int, command: str) -> str:
    """Chain each entry to its predecessor: h_i = SHA256(h_{i-1} || term || cmd).

    This turns the replicated log into a tamper-evident chain (a mini
    blockchain). If any committed entry is altered, every following hash
    changes, so `verify_chain` will reject the log.
    """
    h = hashlib.sha256()
    h.update(bytes.fromhex(prev_hash))
    h.update(term.to_bytes(8, "big"))
    h.update(command.encode("utf-8"))
    return h.hexdigest()


def verify_chain(log: List[LogEntry]) -> bool:
    """Recompute the hash chain over real entries (index >= 1) and check it."""
    prev = GENESIS_HASH
    for i in range(1, len(log)):
        e = log[i]
        if compute_entry_hash(prev, e.term, e.command) != e.entry_hash:
            return False
        prev = e.entry_hash
    return True


def chain_head(log: List[LogEntry]) -> str:
    return log[-1].entry_hash


# ---------------------------------------------------------------------------
# Replicated state machine: a tiny account ledger
# ---------------------------------------------------------------------------
class Ledger:
    """The state machine that committed commands are applied to.

    Commands (plain strings) are one of:
        MINT <account> <amount>          create balance
        XFER <from> <to> <amount>        transfer if sufficient funds
    Deterministic: every replica that applies the same committed prefix in the
    same order reaches the same balances.
    """

    def __init__(self):
        self.balances = {}

    def apply(self, command: str) -> None:
        parts = command.split()
        op = parts[0]
        if op == "MINT":
            acct, amt = parts[1], int(parts[2])
            self.balances[acct] = self.balances.get(acct, 0) + amt
        elif op == "XFER":
            src, dst, amt = parts[1], parts[2], int(parts[3])
            if self.balances.get(src, 0) >= amt:
                self.balances[src] -= amt
                self.balances[dst] = self.balances.get(dst, 0) + amt
        # Unknown / NOP commands are ignored on purpose.

    def snapshot(self):
        return dict(sorted(self.balances.items()))


# ---------------------------------------------------------------------------
# RPC message types (see Raft paper, Figure 2)
# ---------------------------------------------------------------------------
@dataclass
class RequestVote:
    src: int
    dst: int
    term: int
    candidate_id: int
    last_log_index: int
    last_log_term: int
    kind: str = "RequestVote"


@dataclass
class RequestVoteReply:
    src: int
    dst: int
    term: int
    vote_granted: bool
    kind: str = "RequestVoteReply"


@dataclass
class AppendEntries:
    src: int
    dst: int
    term: int
    leader_id: int
    prev_log_index: int
    prev_log_term: int
    entries: List[LogEntry]
    leader_commit: int
    kind: str = "AppendEntries"


@dataclass
class AppendEntriesReply:
    src: int
    dst: int
    term: int
    success: bool
    match_index: int
    kind: str = "AppendEntriesReply"


# ---------------------------------------------------------------------------
# Raft node
# ---------------------------------------------------------------------------
class RaftNode:
    def __init__(self, node_id: int, peers: List[int], rng):
        self.id = node_id
        self.peers = list(peers)                 # ids of all OTHER nodes
        self.cluster_size = len(peers) + 1
        # rng is a seeded random.Random used ONLY for election-timeout jitter.
        # It is timing randomness, NOT security material -- so `random` is fine
        # here. Any key/nonce/secret would instead use `secrets`/`os.urandom`.
        self.rng = rng

        # --- Persistent state (would be written to stable storage) ---
        self.current_term = 0
        self.voted_for: Optional[int] = None
        # log[0] is a sentinel occupying index 0 so real entries are 1-indexed,
        # exactly as in the paper. This keeps prev_log_index arithmetic clean.
        self.log: List[LogEntry] = [LogEntry(0, "<genesis>", GENESIS_HASH)]

        # --- Volatile state ---
        self.role = FOLLOWER
        self.commit_index = 0
        self.last_applied = 0
        self.leader_id: Optional[int] = None
        self.ledger = Ledger()

        # --- Leader volatile state ---
        self.next_index = {}
        self.match_index = {}

        # --- Timers ---
        self.election_deadline = 0
        self.next_heartbeat = 0

        # For observation/tests.
        self.votes_received = set()

    # ----- helpers -------------------------------------------------------
    def last_log_index(self) -> int:
        return len(self.log) - 1

    def last_log_term(self) -> int:
        return self.log[-1].term

    def reset_election_timer(self, t: int) -> None:
        self.election_deadline = t + self.rng.randint(
            ELECTION_TIMEOUT_MIN, ELECTION_TIMEOUT_MAX
        )

    def _apply_committed(self) -> None:
        """Advance the state machine up to commit_index."""
        while self.last_applied < self.commit_index:
            self.last_applied += 1
            self.ledger.apply(self.log[self.last_applied].command)

    def initialize_timers(self, t: int) -> None:
        self.reset_election_timer(t)

    # ----- client interface (leader only) --------------------------------
    def client_append(self, command: str) -> bool:
        """Append a new command to the leader's log (Leader Append-Only)."""
        if self.role != LEADER:
            return False
        prev_hash = self.log[-1].entry_hash
        h = compute_entry_hash(prev_hash, self.current_term, command)
        self.log.append(LogEntry(self.current_term, command, h))
        self.match_index[self.id] = self.last_log_index()
        return True

    # ----- timers (called once per tick) ---------------------------------
    def on_tick(self, t: int) -> List[object]:
        out = []
        if self.role == LEADER:
            if t >= self.next_heartbeat:
                self.next_heartbeat = t + HEARTBEAT_INTERVAL
                for p in self.peers:
                    out.append(self._make_append_entries(p))
        else:
            if t >= self.election_deadline:
                out.extend(self._start_election(t))
        return out

    # ----- election ------------------------------------------------------
    def _start_election(self, t: int) -> List[object]:
        self.role = CANDIDATE
        self.current_term += 1
        self.voted_for = self.id
        self.votes_received = {self.id}
        self.leader_id = None
        self.reset_election_timer(t)

        # Single-node cluster: an instant majority.
        if len(self.votes_received) >= self._majority():
            self._become_leader(t)
            return self.on_tick(t)

        out = []
        for p in self.peers:
            out.append(
                RequestVote(
                    src=self.id,
                    dst=p,
                    term=self.current_term,
                    candidate_id=self.id,
                    last_log_index=self.last_log_index(),
                    last_log_term=self.last_log_term(),
                )
            )
        return out

    def _majority(self) -> int:
        return self.cluster_size // 2 + 1

    def _become_leader(self, t: int) -> None:
        self.role = LEADER
        self.leader_id = self.id
        # Optimistically assume followers match our log, then back off on
        # rejection (nextIndex decrement).
        self.next_index = {p: self.last_log_index() + 1 for p in self.peers}
        self.match_index = {p: 0 for p in self.peers}
        self.match_index[self.id] = self.last_log_index()
        self.next_heartbeat = t  # send heartbeats immediately

    def _step_down(self, term: int) -> None:
        self.current_term = term
        self.role = FOLLOWER
        self.voted_for = None

    # ----- message dispatch ---------------------------------------------
    def handle(self, msg, t: int) -> List[object]:
        # Any message with a higher term forces us to update and step down.
        if msg.term > self.current_term:
            self._step_down(msg.term)

        if msg.kind == "RequestVote":
            return self._handle_request_vote(msg, t)
        if msg.kind == "RequestVoteReply":
            return self._handle_request_vote_reply(msg, t)
        if msg.kind == "AppendEntries":
            return self._handle_append_entries(msg, t)
        if msg.kind == "AppendEntriesReply":
            return self._handle_append_entries_reply(msg, t)
        return []

    # ----- RequestVote ---------------------------------------------------
    def _candidate_log_ok(self, msg: RequestVote) -> bool:
        """Voter grants only if candidate's log is at least as up-to-date:
        higher last term wins; on a tie, the longer log wins (Section 5.4.1).
        """
        if msg.last_log_term != self.last_log_term():
            return msg.last_log_term > self.last_log_term()
        return msg.last_log_index >= self.last_log_index()

    def _handle_request_vote(self, msg: RequestVote, t: int) -> List[object]:
        grant = False
        if msg.term >= self.current_term:
            if self.voted_for in (None, msg.candidate_id) and self._candidate_log_ok(msg):
                grant = True
                self.voted_for = msg.candidate_id
                self.reset_election_timer(t)
        return [
            RequestVoteReply(
                src=self.id,
                dst=msg.src,
                term=self.current_term,
                vote_granted=grant,
            )
        ]

    def _handle_request_vote_reply(self, msg: RequestVoteReply, t: int) -> List[object]:
        if self.role != CANDIDATE or msg.term != self.current_term:
            return []
        if msg.vote_granted:
            self.votes_received.add(msg.src)
            if len(self.votes_received) >= self._majority():
                self._become_leader(t)
                return self.on_tick(t)
        return []

    # ----- AppendEntries -------------------------------------------------
    def _make_append_entries(self, peer: int) -> AppendEntries:
        ni = self.next_index[peer]
        prev_index = ni - 1
        prev_term = self.log[prev_index].term
        # Copy the entries so each replica owns its own LogEntry objects.
        entries = [replace(e) for e in self.log[ni:]]
        return AppendEntries(
            src=self.id,
            dst=peer,
            term=self.current_term,
            leader_id=self.id,
            prev_log_index=prev_index,
            prev_log_term=prev_term,
            entries=entries,
            leader_commit=self.commit_index,
        )

    def _handle_append_entries(self, msg: AppendEntries, t: int) -> List[object]:
        # Reject stale leaders.
        if msg.term < self.current_term:
            return [self._ae_reply(msg, False, 0)]

        # Valid leader for this term: become/stay follower and reset timer.
        self.role = FOLLOWER
        self.leader_id = msg.leader_id
        self.reset_election_timer(t)

        # Log Matching: our log must contain prev_log_index with prev_log_term.
        if msg.prev_log_index > self.last_log_index():
            return [self._ae_reply(msg, False, 0)]
        if self.log[msg.prev_log_index].term != msg.prev_log_term:
            return [self._ae_reply(msg, False, 0)]

        # Append entries, deleting any conflicting suffix.
        index = msg.prev_log_index
        for e in msg.entries:
            index += 1
            if index < len(self.log):
                if self.log[index].term != e.term:
                    del self.log[index:]      # drop conflicting suffix
                    self.log.append(replace(e))
                # else: already present and matching -> keep
            else:
                self.log.append(replace(e))

        last_new_index = msg.prev_log_index + len(msg.entries)

        # Advance commit index and apply.
        if msg.leader_commit > self.commit_index:
            self.commit_index = min(msg.leader_commit, last_new_index)
            self._apply_committed()

        return [self._ae_reply(msg, True, last_new_index)]

    def _ae_reply(self, msg: AppendEntries, success: bool, match_index: int) -> AppendEntriesReply:
        return AppendEntriesReply(
            src=self.id,
            dst=msg.src,
            term=self.current_term,
            success=success,
            match_index=match_index,
        )

    def _handle_append_entries_reply(self, msg: AppendEntriesReply, t: int) -> List[object]:
        if self.role != LEADER or msg.term != self.current_term:
            return []
        if msg.success:
            self.match_index[msg.src] = msg.match_index
            self.next_index[msg.src] = msg.match_index + 1
            self._advance_commit_index()
        else:
            # Log inconsistency: back off and retry on the next heartbeat.
            self.next_index[msg.src] = max(1, self.next_index[msg.src] - 1)
        return []

    def _advance_commit_index(self) -> None:
        """Commit N if a majority has match_index >= N AND log[N] is from the
        current term. The current-term restriction is the Figure-8 safety rule:
        a leader never commits an entry from a previous term by counting
        replicas alone."""
        self.match_index[self.id] = self.last_log_index()
        for n in range(self.last_log_index(), self.commit_index, -1):
            if self.log[n].term != self.current_term:
                continue
            count = sum(1 for nid in self.match_index if self.match_index[nid] >= n)
            if count >= self._majority():
                self.commit_index = n
                self._apply_committed()
                break

    # ----- observation ---------------------------------------------------
    def committed_commands(self) -> List[str]:
        return [self.log[i].command for i in range(1, self.commit_index + 1)]
