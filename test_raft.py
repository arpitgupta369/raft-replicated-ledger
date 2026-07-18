"""
test_raft.py - Correctness tests for the Raft implementation.

Run:  python test_raft.py       (self-contained, no pytest required)
      python -m pytest test_raft.py   (also works if pytest is installed)

The tests verify the properties that matter for a consensus log:
  * a single leader is elected and heartbeats keep it stable;
  * client entries replicate to a majority and commit on every replica;
  * killing the leader triggers a correct re-election;
  * a recovered stale/divergent node repairs its log and converges;
  * the hash chain accepts a valid log and rejects a tampered one;
  * safety: at most one leader per term; stale-log candidates cannot win.
"""

import random

from cluster import Cluster
from raft import (
    RaftNode,
    LEADER,
    FOLLOWER,
    LogEntry,
    compute_entry_hash,
    verify_chain,
    Ledger,
    GENESIS_HASH,
)


# ---------------------------------------------------------------------------
# tiny test harness (so the file runs with plain `python`)
# ---------------------------------------------------------------------------
_PASSED = 0
_FAILED = 0


def check(cond, msg):
    global _PASSED, _FAILED
    if cond:
        _PASSED += 1
        print("  [ok]   " + msg)
    else:
        _FAILED += 1
        print("  [FAIL] " + msg)


# ---------------------------------------------------------------------------
def test_leader_election():
    print("test_leader_election")
    c = Cluster(num_nodes=5, seed=1)
    ldr = c.run_until_leader()
    check(ldr is not None, "a leader is elected")
    leaders = [i for i in c.alive() if c.nodes[i].role == LEADER]
    check(len(leaders) == 1, "exactly one node is leader")
    # Heartbeats keep the leader stable across many ticks.
    term = c.nodes[ldr].current_term
    c.run(30)
    check(c.leader() == ldr, "leader remains stable under heartbeats")
    check(c.nodes[ldr].current_term == term, "term does not churn while stable")


def test_log_replication_and_commit():
    print("test_log_replication_and_commit")
    c = Cluster(num_nodes=5, seed=2)
    ldr = c.run_until_leader()
    for tx in ["MINT alice 100", "MINT bob 40", "XFER alice bob 25"]:
        check(c.submit(tx), "leader accepts: " + tx)
    c.run(15)
    committed = c.nodes[ldr].committed_commands()
    check(len(committed) == 3, "all three entries committed on leader")
    # Every alive replica has the same committed prefix and ledger state.
    ref = c.nodes[ldr].ledger.snapshot()
    check(ref == {"alice": 75, "bob": 65}, "ledger math is correct: " + str(ref))
    for i in c.alive():
        n = c.nodes[i]
        check(n.committed_commands() == committed,
              "node {0} committed prefix matches leader".format(i))
        check(n.ledger.snapshot() == ref,
              "node {0} ledger state matches leader".format(i))


def test_leader_crash_and_reelection():
    print("test_leader_crash_and_reelection")
    c = Cluster(num_nodes=5, seed=3)
    ldr = c.run_until_leader()
    for tx in ["MINT alice 100", "MINT bob 50"]:
        c.submit(tx)
    c.run(15)
    old_term = c.nodes[ldr].current_term
    c.crash(ldr)
    new_ldr = c.run_until_leader()
    check(new_ldr is not None, "a new leader is elected after crash")
    check(new_ldr != ldr, "new leader differs from crashed leader")
    check(c.nodes[new_ldr].current_term > old_term, "new leader has a higher term")
    # New leader must contain all previously committed entries (Leader
    # Completeness): committed transfers survive the failover.
    committed = c.nodes[new_ldr].committed_commands()
    check("MINT alice 100" in committed, "committed entry survived failover")


def test_full_scenario_convergence():
    print("test_full_scenario_convergence")
    c = Cluster(num_nodes=5, seed=7)
    ldr = c.run_until_leader()
    for tx in ["MINT alice 100", "MINT bob 50", "XFER alice bob 30"]:
        c.submit(tx)
    c.run(12)
    c.crash(ldr)
    new_ldr = c.run_until_leader()
    for tx in ["MINT carol 200", "XFER carol alice 75"]:
        c.submit(tx)
    c.run(12)
    c.recover(ldr)
    c.run(20)
    check(c.logs_converged(), "all alive nodes converge on committed log")
    # Recovered old leader ends up with the same ledger as everyone else.
    snaps = [c.nodes[i].ledger.snapshot() for i in c.alive()]
    check(all(s == snaps[0] for s in snaps),
          "every replica has identical ledger state: " + str(snaps[0]))


def test_election_safety_one_leader_per_term():
    print("test_election_safety_one_leader_per_term")
    # Run several independent clusters; no term ever has two leaders.
    ok = True
    for seed in range(8):
        c = Cluster(num_nodes=5, seed=seed)
        c.run_until_leader()
        c.run(40)
        dup = {t: ids for t, ids in c.leaders_by_term().items() if len(ids) > 1}
        if dup:
            ok = False
    check(ok, "no term ever had more than one leader across 8 clusters")


def test_stale_candidate_cannot_win():
    print("test_stale_candidate_cannot_win")
    # A node with a shorter/older log must be denied by an up-to-date voter.
    voter = RaftNode(0, [1, 2], rng=random.Random(0))
    # Give the voter a committed entry at term 2.
    h = compute_entry_hash(GENESIS_HASH, 2, "MINT alice 100")
    voter.log.append(LogEntry(2, "MINT alice 100", h))
    voter.current_term = 2

    from raft import RequestVote
    # Stale candidate: empty log (last term 0), higher election term.
    stale = RequestVote(src=1, dst=0, term=3, candidate_id=1,
                        last_log_index=0, last_log_term=0)
    replies = voter.handle(stale, t=0)
    check(not replies[0].vote_granted,
          "voter rejects candidate with a less up-to-date log")

    # Fresh candidate whose log is at least as up to date is granted the vote.
    voter2 = RaftNode(0, [1, 2], rng=random.Random(0))
    voter2.log.append(LogEntry(2, "MINT alice 100", h))
    voter2.current_term = 2
    fresh = RequestVote(src=1, dst=0, term=3, candidate_id=1,
                        last_log_index=1, last_log_term=2)
    replies2 = voter2.handle(fresh, t=0)
    check(replies2[0].vote_granted, "voter grants vote to up-to-date candidate")


def test_hash_chain_detects_tampering():
    print("test_hash_chain_detects_tampering")
    c = Cluster(num_nodes=3, seed=5)
    c.run_until_leader()
    for tx in ["MINT alice 100", "MINT bob 10"]:
        c.submit(tx)
    c.run(15)
    n = c.nodes[c.leader()]
    check(verify_chain(n.log), "untampered log verifies")
    # Tamper with a committed command; the chain must reject it.
    n.log[1].command = "MINT alice 999999"
    check(not verify_chain(n.log), "tampered log is rejected by the hash chain")


def test_ledger_rejects_overdraft():
    print("test_ledger_rejects_overdraft")
    led = Ledger()
    led.apply("MINT alice 50")
    led.apply("XFER alice bob 80")   # insufficient funds -> no-op
    check(led.snapshot() == {"alice": 50},
          "overdrawn transfer is a no-op: " + str(led.snapshot()))
    led.apply("XFER alice bob 30")
    check(led.snapshot() == {"alice": 20, "bob": 30},
          "valid transfer applies: " + str(led.snapshot()))


def run_all():
    tests = [
        test_leader_election,
        test_log_replication_and_commit,
        test_leader_crash_and_reelection,
        test_full_scenario_convergence,
        test_election_safety_one_leader_per_term,
        test_stale_candidate_cannot_win,
        test_hash_chain_detects_tampering,
        test_ledger_rejects_overdraft,
    ]
    for t in tests:
        t()
    print("\n{0} passed, {1} failed".format(_PASSED, _FAILED))
    return _FAILED == 0


if __name__ == "__main__":
    import sys
    sys.exit(0 if run_all() else 1)
