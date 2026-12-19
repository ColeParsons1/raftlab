"""Deterministic fault scenarios.  Each returns ``(cluster, report)`` where
``report`` is a dict of checks that the CLI prints and the tests assert.

* ``election``  -- cold start: a leader emerges within bounded ticks, then
                   the leader crashes and a new one is elected.
* ``partition`` -- the leader is cut off in the largest possible minority
                   ((n - 1) // 2 nodes; with 5 nodes, it and one follower).  The
                   majority elects a new leader and commits writes; writes
                   sent to the stranded old leader never commit and are
                   discarded when the partition heals.
* ``heal``      -- one follower is isolated while the cluster commits a
                   batch of writes; after healing it catches up to the
                   identical log.
* ``oneway``    -- a follower can still send but hears nobody (every link
                   into it fails).  It keeps timing out; without PreVote
                   its ever-higher terms repeatedly depose working
                   leaders, with PreVote the cluster ignores it.
* ``transfer``  -- the leader hands leadership to a chosen follower with
                   TimeoutNow; no write is lost and no timeout is waited.
* ``churn``     -- randomized crashes, restarts, partitions and client
                   writes for a long run, with every safety invariant
                   checked on every tick.
"""

import random

from .cluster import Cluster

ELECTION_BOUND = 150  # ticks; timeouts are 15-30 ticks, latency 1-3


def _wait_leader(cluster, max_ticks=ELECTION_BOUND, group=None):
    used = cluster.run_until(lambda c: c.stable_leader(group) is not None,
                             max_ticks)
    return used, cluster.stable_leader(group)


def _commit_writes(cluster, count, prefix, spacing=3):
    """Submit ``count`` writes to the current leader; return accepted list."""
    accepted = []
    for i in range(count):
        res = cluster.submit("%s%d" % (prefix, i))
        if res is not None:
            accepted.append(res)
        cluster.run(spacing)
    return accepted


def election(seed=7, n=5, drop_rate=None, pre_vote=False,
          check_quorum=False):
    c = Cluster(n=n, seed=seed, pre_vote=pre_vote, drop_rate=drop_rate or 0.0,
                check_quorum=check_quorum)
    c.note("cluster of %d nodes boots; everyone is a follower" % n)
    first_ticks, first = _wait_leader(c)
    c.run(20)
    c.crash(first)
    second_ticks, second = _wait_leader(c)
    c.run(20)
    return c, {
        "first_leader": first,
        "ticks_to_first_leader": first_ticks,
        "second_leader": second,
        "ticks_to_reelection": second_ticks,
        "leader_within_bound": first_ticks is not None and second_ticks is not None,
        "violations": len(c.violations),
    }


def partition(seed=7, n=5, drop_rate=None, pre_vote=False,
          check_quorum=False):
    c = Cluster(n=n, seed=seed, pre_vote=pre_vote, drop_rate=drop_rate or 0.0,
                check_quorum=check_quorum)
    _, old = _wait_leader(c)
    before = _commit_writes(c, 3, "pre-")
    c.run(20)
    others = [x for x in c.ids if x != old]
    # the largest group that is still a minority: (n - 1) // 2 nodes,
    # the old leader plus as many followers as that allows
    cut = (n - 1) // 2 - 1
    minority = [old] + others[:cut]
    majority = others[cut:]
    c.partition(minority, majority)
    # writes to the stranded leader: it still believes it leads
    stranded = []
    for i in range(3):
        res = c.submit("lost-%d" % i, node=old)
        if res is not None:
            stranded.append(res)
        c.run(2)
    _, new = _wait_leader(c, group=majority)
    during = _commit_writes(c, 5, "maj-") if new is not None else []
    c.run(30)
    majority_committed = [r for r in during if c.is_committed(r[1], r[2])]
    c.heal()
    c.run(120)
    survivors = all(c.is_committed(idx, term) for _, idx, term in before + during)
    stranded_committed = [r for r in stranded if c.is_committed(r[1], r[2])]
    logs = {tuple(c.nodes[x].committed_log()) for x in c.ids}
    return c, {
        "old_leader": old,
        "minority": minority,
        "new_leader": new,
        "writes_committed_by_majority": len(majority_committed),
        "majority_writes_survive_heal": survivors and len(majority_committed) == len(during) > 0,
        "stranded_writes_committed": len(stranded_committed),
        "logs_converged": len(logs) == 1,
        "violations": len(c.violations),
    }


def heal(seed=7, n=5, drop_rate=None, pre_vote=False,
          check_quorum=False):
    c = Cluster(n=n, seed=seed, pre_vote=pre_vote, drop_rate=drop_rate or 0.0,
                check_quorum=check_quorum)
    _, lead = _wait_leader(c)
    _commit_writes(c, 2, "a")
    c.run(15)
    lagger = [x for x in c.ids if x != lead][0]
    c.isolate(lagger)
    c.run(5)
    writes = []
    for burst in range(4):
        writes += _commit_writes(c, 10, "b%d-" % burst, spacing=1)
        if c.leader() is None:
            _wait_leader(c, group=[x for x in c.ids if x != lagger])
    c.run(30)
    lag_before = c.nodes[lagger].commit_index
    cluster_commit = c.commit_index()
    c.heal()
    caught = c.run_until(
        lambda cl: cl.nodes[lagger].commit_index >= cluster_commit, 400)
    c.run(20)
    node = c.nodes[lagger]
    identical = (node.commit_index >= cluster_commit and all(
        node.log[i].as_tuple() == c.committed[i]
        for i in range(1, cluster_commit + 1)))
    return c, {
        "lagging_node": lagger,
        "lagger_commit_before_heal": lag_before,
        "cluster_commit_before_heal": cluster_commit,
        "ticks_to_catch_up": caught,
        "caught_up": caught is not None,
        "identical_log": identical,
        "writes_committed": sum(1 for r in writes if c.is_committed(r[1], r[2])),
        "violations": len(c.violations),
    }


def oneway(seed=7, n=5, drop_rate=None, pre_vote=False, check_quorum=False,
           fault_ticks=400):
    c = Cluster(n=n, seed=seed, pre_vote=pre_vote, check_quorum=check_quorum,
                drop_rate=drop_rate or 0.0)
    _, lead = _wait_leader(c)
    deaf = [x for x in c.ids if x != lead][0]
    for x in c.ids:
        if x != deaf:
            c.block(x, deaf)
    start_term = max(c.nodes[x].current_term for x in c.ids)
    mark = len(c.timeline)
    accepted = []
    for _ in range(fault_ticks // 4):
        res = c.submit()
        if res is not None:
            accepted.append(res)
        c.run(4)
    elections = sum(1 for _, t in c.timeline[mark:] if "becomes LEADER" in t)
    deaf_term = c.nodes[deaf].current_term
    c.heal()
    _wait_leader(c)
    c.run(60)
    committed = sum(1 for r in accepted if c.is_committed(r[1], r[2]))
    logs = {tuple(c.nodes[x].committed_log()) for x in c.ids}
    return c, {
        "deaf_node": deaf,
        "leader_before": lead,
        "elections_during_fault": elections,
        "terms_added_during_fault": deaf_term - start_term,
        "writes_accepted": len(accepted),
        "writes_committed": committed,
        "logs_converged": len(logs) == 1,
        "violations": len(c.violations),
    }


def transfer(seed=7, n=5, drop_rate=None, pre_vote=False,
             check_quorum=False):
    c = Cluster(n=n, seed=seed, pre_vote=pre_vote, check_quorum=check_quorum,
                drop_rate=drop_rate or 0.0)
    _, old = _wait_leader(c)
    before = _commit_writes(c, 5, "pre-")
    target = max(x for x in c.ids if x != old)
    started = c.transfer(target)
    used = c.run_until(lambda cl: cl.stable_leader() == target, ELECTION_BOUND)
    after = _commit_writes(c, 5, "post-")
    c.run(30)
    writes = before + after
    return c, {
        "old_leader": old,
        "target": target,
        "transfer_started": started,
        "ticks_to_new_leader": used,
        "new_leader": c.stable_leader(),
        "writes_committed": sum(1 for r in writes if c.is_committed(r[1], r[2])),
        "writes_accepted": len(writes),
        "violations": len(c.violations),
    }


def churn(seed=7, n=5, drop_rate=None, ticks=3000, pre_vote=False,
          check_quorum=False):
    c = Cluster(n=n, seed=seed, pre_vote=pre_vote,
                drop_rate=0.02 if drop_rate is None else drop_rate,
                check_quorum=check_quorum)
    rng = random.Random(seed * 7919 + 1)
    accepted = []
    crashes = partitions = 0
    for t in range(ticks):
        r = rng.random()
        down = [x for x in c.ids if x not in c.live()]
        if r < 0.004 and len(down) < (n - 1) // 2:
            c.crash(rng.choice(c.live()))
            crashes += 1
        elif r < 0.010 and down:
            c.restart(rng.choice(down))
        elif r < 0.013 and not c.network.partitioned:
            ids = list(c.ids)
            rng.shuffle(ids)
            cut = rng.randint(1, n - 1)
            c.partition(sorted(ids[:cut]), sorted(ids[cut:]))
            partitions += 1
        elif r < 0.020 and c.network.partitioned:
            c.heal()
        elif r < 0.12:
            res = c.submit()
            if res is not None:
                accepted.append(res)
        c.step()
    # recover everything and let the cluster settle
    for x in list(c.ids):
        if x not in c.live():
            c.restart(x)
    c.heal()
    _wait_leader(c, max_ticks=400)
    c.run(200)
    logs = {tuple(c.nodes[x].committed_log()) for x in c.ids}
    terms = sorted(c.leaders_by_term)
    return c, {
        "ticks": ticks,
        "crashes": crashes,
        "partitions": partitions,
        "writes_accepted": len(accepted),
        "writes_committed": sum(1 for r in accepted if c.is_committed(r[1], r[2])),
        "terms_with_leader": len(terms),
        "final_commit_index": c.commit_index(),
        "logs_converged": len(logs) == 1,
        "violations": len(c.violations),
    }


# ``drop_rate`` (None = the scenario's default: 0 except churn's 2%) adds
# random message loss on top of each scenario's own faults.
#
# Every scenario crashes or cuts off at least one node and still needs a
# working majority, which takes three nodes.  The upper bound keeps a run
# inside the CLI's time budget.
MIN_NODES = 3
MAX_NODES = 25

SCENARIOS = {
    "election": election,
    "partition": partition,
    "heal": heal,
    "oneway": oneway,
    "transfer": transfer,
    "churn": churn,
}
