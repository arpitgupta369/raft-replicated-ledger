"""
cluster.py - A deterministic, in-memory simulated network that drives a set of
RaftNode instances. This is what lets us reproduce elections, replication and
crashes without real sockets or wall-clock timing.

Model
-----
Time advances in integer "ticks". Each tick:
  1. every ALIVE node processes its inbox (messages that arrived last tick),
     producing replies;
  2. every alive node runs its timers (on_tick), possibly starting an election
     or emitting heartbeats;
  3. all emitted messages are routed into the destination inbox for delivery on
     the NEXT tick (a one-tick network delay).

Crashed nodes do not tick and all messages to/from them are dropped, exactly
like a crashed process. Recovering a node re-arms its election timer but keeps
its persistent state (term, votedFor, log) -- as Raft requires.
"""

import random

from raft import RaftNode, LEADER, verify_chain, chain_head


class Cluster:
    def __init__(self, num_nodes: int, seed: int = 42):
        self.nodes = {}
        self.inbox = {i: [] for i in range(num_nodes)}
        self.down = set()
        self.t = 0
        ids = list(range(num_nodes))
        for i in ids:
            peers = [j for j in ids if j != i]
            # Per-node seeded RNG => distinct-but-reproducible election timeouts.
            rng = random.Random(seed * 1000 + i)
            self.nodes[i] = RaftNode(i, peers, rng)
            self.nodes[i].initialize_timers(self.t)

    # ----- driving the simulation ---------------------------------------
    def tick(self) -> None:
        self.t += 1
        outbox = []

        # 1) deliver queued messages
        for i, node in self.nodes.items():
            if i in self.down:
                self.inbox[i] = []      # crashed: drop anything queued
                continue
            pending, self.inbox[i] = self.inbox[i], []
            for msg in pending:
                outbox.extend(node.handle(msg, self.t))

        # 2) timers
        for i, node in self.nodes.items():
            if i in self.down:
                continue
            outbox.extend(node.on_tick(self.t))

        # 3) route (one-tick delay); drop messages to/from crashed nodes
        for msg in outbox:
            if msg.src in self.down or msg.dst in self.down:
                continue
            self.inbox[msg.dst].append(msg)

    def run(self, ticks: int) -> None:
        for _ in range(ticks):
            self.tick()

    def run_until_leader(self, max_ticks: int = 200):
        for _ in range(max_ticks):
            self.tick()
            ldr = self.leader()
            if ldr is not None:
                return ldr
        return None

    # ----- fault injection ----------------------------------------------
    def crash(self, node_id: int) -> None:
        self.down.add(node_id)
        self.inbox[node_id] = []

    def recover(self, node_id: int) -> None:
        self.down.discard(node_id)
        # Re-arm the election timer relative to "now" so the recovered node
        # does not immediately time out on stale deadlines.
        self.nodes[node_id].initialize_timers(self.t)

    # ----- inspection ----------------------------------------------------
    def alive(self):
        return [i for i in self.nodes if i not in self.down]

    def leader(self):
        """Return the id of a node that believes it is leader for the highest
        term (and is alive). None if there is no such node right now."""
        best = None
        best_term = -1
        for i in self.alive():
            n = self.nodes[i]
            if n.role == LEADER and n.current_term > best_term:
                best, best_term = i, n.current_term
        return best

    def submit(self, command: str) -> bool:
        ldr = self.leader()
        if ldr is None:
            return False
        return self.nodes[ldr].client_append(command)

    def leaders_by_term(self):
        """Map term -> set of node ids that were leaders in that term.
        Used to assert Election Safety (<= 1 leader per term)."""
        result = {}
        for n in self.nodes.values():
            if n.role == LEADER:
                result.setdefault(n.current_term, set()).add(n.id)
        return result

    def logs_converged(self, up_to_committed: bool = True) -> bool:
        """True if all ALIVE nodes agree on their committed prefix, that prefix
        forms a valid hash chain, and the chain heads match."""
        alive = self.alive()
        if not alive:
            return True
        ref = self.nodes[alive[0]]
        ref_commands = ref.committed_commands()
        for i in alive:
            n = self.nodes[i]
            if not verify_chain(n.log):
                return False
            if n.committed_commands() != ref_commands:
                return False
        return True

    def print_state(self, label: str = "") -> None:
        if label:
            print(label)
        for i in sorted(self.nodes):
            n = self.nodes[i]
            status = "DOWN" if i in self.down else n.role.upper()
            head = chain_head(n.log)[:10]
            print(
                "  node {0}: {1:<9} term={2} commit={3} loglen={4} head={5}".format(
                    i, status, n.current_term, n.commit_index, n.last_log_index(), head
                )
            )
