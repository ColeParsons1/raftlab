"""``python3 -m raftlab --scenario election|partition|heal|churn --seed 7``"""

import argparse
import sys

from .scenarios import MAX_NODES, MIN_NODES, SCENARIOS


def main(argv=None):
    p = argparse.ArgumentParser(prog="python3 -m raftlab",
                                description="Run a deterministic Raft fault scenario.")
    p.add_argument("--scenario", choices=sorted(SCENARIOS), default="election")
    p.add_argument("--seed", type=int, default=7)
    p.add_argument("--nodes", type=int, default=5)
    p.add_argument("--prevote", action="store_true",
                   help="enable PreVote on every node")
    p.add_argument("--timeline", type=int, default=60,
                   help="max timeline lines to print (0 = none, -1 = all)")
    args = p.parse_args(argv)
    if not MIN_NODES <= args.nodes <= MAX_NODES:
        p.error("--nodes must be between %d and %d (got %d): every scenario "
                "takes a node down and still needs a majority"
                % (MIN_NODES, MAX_NODES, args.nodes))
    if args.timeline < -1:
        p.error("--timeline must be -1 (all), 0 (none) or a positive count")

    cluster, report = SCENARIOS[args.scenario](seed=args.seed, n=args.nodes,
                                               pre_vote=args.prevote)
    print("== raftlab scenario %r, seed %d, %d nodes%s, %d ticks =="
          % (args.scenario, args.seed, args.nodes,
             ", prevote" if args.prevote else "", cluster.now))
    if args.timeline:
        rows = cluster.timeline
        limit = len(rows) if args.timeline < 0 else args.timeline
        print("\n-- timeline (%d of %d events) --" % (min(limit, len(rows)), len(rows)))
        print(cluster.format_timeline(limit))
    print("\n-- final state --")
    print(cluster.summary())
    stats = cluster.network.stats
    print("\nmessages: %(sent)d sent, %(delivered)d delivered, %(dropped)d dropped, "
          "%(partitioned)d blocked by partitions" % stats)
    print("\n-- checks --")
    for key, value in report.items():
        print("  %-30s %s" % (key, value))
    ok = report.get("violations", 0) == 0
    print("\nsafety invariants: %s" % ("OK" if ok else "VIOLATED"))
    return 0 if ok else 1


if __name__ == "__main__":
    sys.exit(main())
