"""Randomized fault-schedule fuzzer for the safety checker.

A *schedule* is a list of fault events, each a tuple whose first item is
the tick it fires at::

    (tick, "crash", node)          (tick, "restart", node)
    (tick, "partition", groups)    (tick, "heal")
    (tick, "block", src, dst)      (tick, "clock", node, rate)

``generate`` draws a schedule from a seed, ``run_schedule`` replays one
against a fresh cluster under steady client load (a write to the leader
every few ticks) with every invariant checked each tick, and ``fuzz``
runs many seeds and returns the failing ones.  Events that make no sense
when replayed (restarting a live node, crashing a dead one) are skipped,
so any sub-list of a schedule is itself a valid schedule.

``python3 -m raftlab.fuzz --runs 50 --seed 1``
"""

import argparse
import random
import sys

from .cluster import Cluster
from .node import RaftNode

KINDS = ("crash", "restart", "partition", "heal", "block", "clock")


def generate(rng, n=5, ticks=600, events=30):
    """Draw a random fault schedule of ``events`` events over ``ticks``."""
    ids = list(range(1, n + 1))
    out = []
    for _ in range(events):
        tick = rng.randrange(ticks)
        kind = rng.choice(KINDS)
        if kind in ("crash", "restart"):
            out.append((tick, kind, rng.choice(ids)))
        elif kind == "partition":
            shuffled = ids[:]
            rng.shuffle(shuffled)
            cut = rng.randint(1, n - 1)
            out.append((tick, kind, (tuple(sorted(shuffled[:cut])),
                                     tuple(sorted(shuffled[cut:])))))
        elif kind == "heal":
            out.append((tick, kind))
        elif kind == "block":
            a, b = rng.sample(ids, 2)
            out.append((tick, kind, a, b))
        else:
            out.append((tick, kind, rng.choice(ids),
                        rng.choice((0.25, 0.5, 2.0, 3.0))))
    out.sort(key=lambda e: (e[0], KINDS.index(e[1])))
    return out


def _apply(c, event):
    kind = event[1]
    if kind == "crash":
        if event[2] in c.live():
            c.crash(event[2])
    elif kind == "restart":
        if event[2] not in c.live():
            c.restart(event[2])
    elif kind == "partition":
        c.partition(*[list(g) for g in event[2]])
    elif kind == "heal":
        c.heal()
    elif kind == "block":
        c.block(event[2], event[3])
    elif kind == "clock":
        c.set_clock_rate(event[2], event[3])


def run_schedule(schedule, n=5, seed=0, ticks=600, settle=300,
                 write_every=3, drop_rate=0.0, pre_vote=False,
                 check_quorum=False, node_class=RaftNode):
    """Replay ``schedule``; returns the cluster (see ``cluster.violations``).

    After ``ticks`` every node is restarted, the network healed and clocks
    reset, then the cluster runs ``settle`` more ticks.  A node's own
    defensive assertion (asked to overwrite a committed entry) is recorded
    as a violation and ends the run.
    """
    c = Cluster(n=n, seed=seed, drop_rate=drop_rate, pre_vote=pre_vote,
                check_quorum=check_quorum, node_class=node_class)
    by_tick = {}
    for event in schedule:
        by_tick.setdefault(event[0], []).append(event)
    try:
        for t in range(ticks):
            for event in by_tick.get(t, ()):
                _apply(c, event)
            if t % write_every == 0:
                c.submit()
            c.step()
        for nid in c.ids:
            if nid not in c.live():
                c.restart(nid)
            c._clock_rate[nid] = 1.0
        c.heal()
        c.run(settle)
    except AssertionError as exc:
        c._violation("node assertion: %s" % exc)
    return c


def fuzz(runs=50, seed=0, n=5, ticks=600, events=30, **kw):
    """Run ``runs`` random schedules; return a list of failing cases.

    Each case is ``(run_seed, schedule, violations)``.
    """
    master = random.Random(seed)
    failures = []
    for _ in range(runs):
        run_seed = master.randrange(2 ** 31)
        schedule = generate(random.Random(run_seed), n=n, ticks=ticks,
                            events=events)
        c = run_schedule(schedule, n=n, seed=run_seed, ticks=ticks, **kw)
        if c.violations:
            failures.append((run_seed, schedule, list(c.violations)))
    return failures


def main(argv=None):
    p = argparse.ArgumentParser(prog="python3 -m raftlab.fuzz",
                                description="Search random fault schedules "
                                            "for Raft safety violations.")
    p.add_argument("--runs", type=int, default=50)
    p.add_argument("--seed", type=int, default=1)
    p.add_argument("--nodes", type=int, default=5)
    p.add_argument("--ticks", type=int, default=600)
    p.add_argument("--events", type=int, default=30)
    p.add_argument("--drop-rate", type=float, default=0.0)
    p.add_argument("--prevote", action="store_true")
    p.add_argument("--checkquorum", action="store_true")
    args = p.parse_args(argv)
    if not 3 <= args.nodes <= 25:
        p.error("--nodes must be between 3 and 25")
    if args.runs < 1 or args.ticks < 1 or args.events < 0:
        p.error("--runs and --ticks must be positive, --events >= 0")
    if not 0.0 <= args.drop_rate < 1.0:
        p.error("--drop-rate must be in [0, 1)")
    failures = fuzz(runs=args.runs, seed=args.seed, n=args.nodes,
                    ticks=args.ticks, events=args.events,
                    drop_rate=args.drop_rate, pre_vote=args.prevote,
                    check_quorum=args.checkquorum)
    print("fuzzed %d schedules (%d nodes, %d ticks, %d fault events each): "
          "%d failing" % (args.runs, args.nodes, args.ticks, args.events,
                          len(failures)))
    for run_seed, schedule, violations in failures:
        print("\nrun seed %d: %d violations, first at t=%d: %s"
              % (run_seed, len(violations), violations[0][0], violations[0][1]))
    return 1 if failures else 0


if __name__ == "__main__":
    sys.exit(main())
