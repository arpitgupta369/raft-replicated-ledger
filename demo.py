"""
demo.py - End-to-end Raft demonstration.

Scenario:
  1. Start a 5-node cluster; tick until a leader is elected.
  2. Client submits ledger transactions; they replicate and commit.
  3. Kill the leader; the remaining nodes re-elect a new leader.
  4. Submit more transactions under the new leader.
  5. Recover the old leader; it catches up via log repair.
  6. Show that every alive node converges on the same committed log, the same
     hash-chain head, and the same ledger state.

Run:  python demo.py --demo   (or just: python demo.py)
"""

import sys

from cluster import Cluster
from raft import chain_head, verify_chain


def main() -> int:
    print("=" * 68)
    print("Raft-replicated ledger : leader election + log replication demo")
    print("=" * 68)

    cluster = Cluster(num_nodes=5, seed=7)

    # --- 1. Elect the first leader -------------------------------------
    leader = cluster.run_until_leader()
    assert leader is not None, "no leader was elected"
    print("\n[1] First election")
    print("    -> node {0} elected leader for term {1}".format(
        leader, cluster.nodes[leader].current_term))

    # --- 2. Replicate a batch of transactions --------------------------
    tx_batch_1 = [
        "MINT alice 100",
        "MINT bob 50",
        "XFER alice bob 30",
    ]
    print("\n[2] Client submits transactions to the leader:")
    for tx in tx_batch_1:
        ok = cluster.submit(tx)
        print("    submit {0:<18} accepted={1}".format(tx, ok))
    cluster.run(12)   # let entries replicate and commit
    cluster.print_state("\n    cluster state after replication:")

    # --- 3. Kill the leader --------------------------------------------
    print("\n[3] Crashing the leader (node {0}) ...".format(leader))
    old_leader = leader
    cluster.crash(old_leader)

    new_leader = cluster.run_until_leader()
    assert new_leader is not None, "cluster failed to re-elect after crash"
    assert new_leader != old_leader
    print("    -> node {0} elected NEW leader for term {1}".format(
        new_leader, cluster.nodes[new_leader].current_term))

    # --- 4. Replicate more transactions with the new leader ------------
    tx_batch_2 = [
        "MINT carol 200",
        "XFER carol alice 75",
    ]
    print("\n[4] Client submits more transactions to the new leader:")
    for tx in tx_batch_2:
        ok = cluster.submit(tx)
        print("    submit {0:<18} accepted={1}".format(tx, ok))
    cluster.run(12)

    # --- 5. Recover the old leader; it must catch up -------------------
    print("\n[5] Recovering old leader (node {0}); it rejoins as a follower "
          "and repairs its log ...".format(old_leader))
    cluster.recover(old_leader)
    cluster.run(20)
    cluster.print_state("\n    cluster state after recovery:")

    # --- 6. Verify convergence -----------------------------------------
    print("\n[6] Convergence check")
    ref = cluster.nodes[cluster.alive()[0]]
    ref_commands = ref.committed_commands()
    ref_head = chain_head(ref.log[: ref.commit_index + 1])
    all_ok = True
    for i in sorted(cluster.alive()):
        n = cluster.nodes[i]
        cmds = n.committed_commands()
        head = chain_head(n.log[: n.commit_index + 1])
        same = (cmds == ref_commands) and (head == ref_head) and verify_chain(n.log)
        all_ok = all_ok and same
        print("    node {0}: committed={1} chain_ok={2} converged={3}".format(
            i, len(cmds), verify_chain(n.log), same))

    print("\n    committed ledger log (agreed by all):")
    for idx, cmd in enumerate(ref_commands, start=1):
        print("      {0:>2}. {1}".format(idx, cmd))

    print("\n    final ledger state (replicated state machine):")
    print("      {0}".format(ref.ledger.snapshot()))
    print("    committed chain head: {0}".format(ref_head[:24] + "..."))

    # Safety: at most one leader per term.
    dup = {term: ids for term, ids in cluster.leaders_by_term().items() if len(ids) > 1}
    election_safe = len(dup) == 0

    print("\n[7] Safety assertions")
    print("    Election Safety (<=1 leader/term): {0}".format(election_safe))
    print("    Logs converged + hash chains valid: {0}".format(all_ok))

    ok = all_ok and election_safe
    print("\n" + ("RESULT: PASS - all replicas agree." if ok
                  else "RESULT: FAIL"))
    return 0 if ok else 1


if __name__ == "__main__":
    # Accept an optional --demo flag for consistency with the task spec.
    if len(sys.argv) > 1 and sys.argv[1] not in ("--demo",):
        print("usage: python demo.py [--demo]")
        sys.exit(2)
    sys.exit(main())
