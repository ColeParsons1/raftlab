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
so any sub-list of a schedule is itself a valid schedule.  That is what
lets ``shrink`` cut a failing schedule down to a minimal reproducer.

``python3 -m raftlab.fuzz --runs 50 --seed 1``
``python3 -m raftlab.fuzz --runs 10 --bug careless-vote --shrink``
"""

import argparse
import random
import sys

from .cluster import Cluster
from .node import RaftNode

class CarelessVoter(RaftNode):
    """Planted bug: grants votes without the up-to-date-log check."""

    def _on_request_vote(self, msg):
        granted = (msg["term"] == self.current_term
                   and self.voted_for in (None, msg["src"]))
        if granted:
            self.voted_for = msg["src"]
            self._reset_election_timer()
        return [self._msg(msg["src"], "vote_reply", granted=granted)]


PLANTED_BUGS = {
    "careless-vote": CarelessVoter,
}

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
                 check_quorum=False, node_class=RaftNode,
                 stop_on_violation=False):
    """Replay ``schedule``; returns the cluster (see ``cluster.violations``).

    After ``ticks`` every node is restarted, the network healed and clocks
    reset, then the cluster runs ``settle`` more ticks.  A node's own
    defensive assertion (asked to overwrite a committed entry) is recorded
    as a violation and ends the run; ``stop_on_violation`` also ends it at
    the first checker violation (used while shrinking).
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
            if stop_on_violation and c.violations:
                return c
        for nid in c.ids:
            if nid not in c.live():
                c.restart(nid)
            c._clock_rate[nid] = 1.0
        c.heal()
        c.run(settle)
    except AssertionError as exc:
        c._violation("node assertion: %s" % exc)
    return c


def shrink(schedule, fails):
    """Return a 1-minimal sub-list of ``schedule`` for which ``fails`` holds.

    Delta debugging: try dropping halves, then quarters, and so on down to
    single events, keeping any reduction that still fails.  The result
    fails, and removing any single event from it makes it pass.
    """
    current = list(schedule)
    chunk = max(1, len(current) // 2)
    while current:
        removed = False
        i = 0
        while i < len(current):
            candidate = current[:i] + current[i + chunk:]
            if fails(candidate):
                current = candidate
                removed = True
            else:
                i += chunk
        if chunk == 1 and not removed:
            break
        if not removed:
            chunk = max(1, chunk // 2)
    return current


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
    p.add_argument("--bug", choices=sorted(PLANTED_BUGS),
                   help="run a node with a deliberately planted bug")
    p.add_argument("--shrink", action="store_true",
                   help="shrink the first failing schedule to a minimal one")
    args = p.parse_args(argv)
    if not 3 <= args.nodes <= 25:
        p.error("--nodes must be between 3 and 25")
    if args.runs < 1 or args.ticks < 1 or args.events < 0:
        p.error("--runs and --ticks must be positive, --events >= 0")
    if not 0.0 <= args.drop_rate < 1.0:
        p.error("--drop-rate must be in [0, 1)")
    opts = dict(n=args.nodes, ticks=args.ticks, drop_rate=args.drop_rate,
                pre_vote=args.prevote, check_quorum=args.checkquorum,
                node_class=PLANTED_BUGS.get(args.bug, RaftNode))
    failures = fuzz(runs=args.runs, seed=args.seed, events=args.events,
                    **opts)
    print("fuzzed %d schedules (%d nodes, %d ticks, %d fault events each): "
          "%d failing" % (args.runs, args.nodes, args.ticks, args.events,
                          len(failures)))
    for run_seed, schedule, violations in failures:
        print("\nrun seed %d: %d violations, first at t=%d: %s"
              % (run_seed, len(violations), violations[0][0], violations[0][1]))
    if args.shrink and failures:
        run_seed, schedule, _ = failures[0]

        def fails(candidate):
            return bool(run_schedule(candidate, seed=run_seed,
                                     stop_on_violation=True,
                                     **opts).violations)

        small = shrink(schedule, fails)
        c = run_schedule(small, seed=run_seed, stop_on_violation=True, **opts)
        print("\nshrunk run seed %d from %d to %d fault events:"
              % (run_seed, len(schedule), len(small)))
        for event in small:
            print("  t=%-4d %s %s" % (event[0], event[1],
                                      " ".join(str(x) for x in event[2:])))
        print("  -> t=%d: %s" % c.violations[0])
    return 1 if failures else 0


if __name__ == "__main__":
    sys.exit(main())
