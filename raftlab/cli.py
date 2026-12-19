"""``python3 -m raftlab --scenario election|partition|heal|oneway|transfer|churn --seed 7``"""

import argparse
import json
import sys

from .scenarios import MAX_NODES, MIN_NODES, SCENARIOS

# scenarios whose length is adjustable, and the keyword that sets it
TICKS_ARG = {"churn": "ticks", "oneway": "fault_ticks"}


def main(argv=None):
    p = argparse.ArgumentParser(prog="python3 -m raftlab",
                                description="Run a deterministic Raft fault scenario.")
    p.add_argument("--scenario", choices=sorted(SCENARIOS), default="election")
    p.add_argument("--seed", type=int, default=7)
    p.add_argument("--nodes", type=int, default=5)
    p.add_argument("--prevote", action="store_true",
                   help="enable PreVote on every node")
    p.add_argument("--checkquorum", action="store_true",
                   help="leaders step down without a majority (CheckQuorum)")
    p.add_argument("--drop-rate", type=float,
                   help="random message loss in [0, 1) (default 0; churn 0.02)")
    p.add_argument("--ticks", type=int,
                   help="length of the fault phase (churn: 3000, oneway: 400)")
    p.add_argument("--json", action="store_true",
                   help="print one JSON object (report, nodes, messages, "
                        "timeline) instead of text")
    p.add_argument("--node", type=int,
                   help="only show timeline events about this node")
    p.add_argument("--timeline", type=int, default=60,
                   help="max timeline lines to print (0 = none, -1 = all)")
    args = p.parse_args(argv)
    if not MIN_NODES <= args.nodes <= MAX_NODES:
        p.error("--nodes must be between %d and %d (got %d): every scenario "
                "takes a node down and still needs a majority"
                % (MIN_NODES, MAX_NODES, args.nodes))
    if args.timeline < -1:
        p.error("--timeline must be -1 (all), 0 (none) or a positive count")
    if args.node is not None and not 1 <= args.node <= args.nodes:
        p.error("--node must be between 1 and %d" % args.nodes)
    extra = {}
    if args.drop_rate is not None:
        if not 0.0 <= args.drop_rate < 1.0:
            p.error("--drop-rate must be in [0, 1)")
        extra["drop_rate"] = args.drop_rate
    if args.ticks is not None:
        if args.scenario not in TICKS_ARG:
            p.error("--ticks only applies to %s"
                    % " and ".join(sorted(TICKS_ARG)))
        if not 1 <= args.ticks <= 100000:
            p.error("--ticks must be between 1 and 100000")
        extra[TICKS_ARG[args.scenario]] = args.ticks

    cluster, report = SCENARIOS[args.scenario](seed=args.seed, n=args.nodes,
                                               pre_vote=args.prevote,
                                               check_quorum=args.checkquorum,
                                               **extra)
    ok = report.get("violations", 0) == 0
    all_rows = cluster.timeline if args.node is None \
        else cluster.timeline_for(args.node)
    if args.json:
        rows = all_rows
        if args.timeline >= 0:
            rows = rows[:args.timeline]
        print(json.dumps({
            "scenario": args.scenario, "seed": args.seed, "nodes": args.nodes,
            "pre_vote": args.prevote, "check_quorum": args.checkquorum,
            "ticks": cluster.now, "report": report,
            "final_state": [{
                "id": nid,
                "role": "down" if nid not in cluster.live()
                        else cluster.nodes[nid].role,
                "term": cluster.nodes[nid].current_term,
                "log": cluster.nodes[nid].last_index,
                "commit": cluster.nodes[nid].commit_index,
                "applied": len(cluster.nodes[nid].applied)}
                for nid in cluster.ids],
            "messages": cluster.network.stats,
            "violations": [{"tick": t, "text": v}
                           for t, v in cluster.violations],
            "timeline": [{"tick": t, "text": text} for t, text in rows],
            "safe": ok,
        }, indent=2))
        return 0 if ok else 1
    print("== raftlab scenario %r, seed %d, %d nodes%s, %d ticks =="
          % (args.scenario, args.seed, args.nodes,
             "".join(", " + f for f, on in (("prevote", args.prevote),
                                            ("checkquorum", args.checkquorum))
                     if on), cluster.now))
    if args.timeline:
        rows = all_rows
        limit = len(rows) if args.timeline < 0 else args.timeline
        print("\n-- timeline (%d of %d events%s) --"
              % (min(limit, len(rows)), len(rows),
                 "" if args.node is None else " about node %d" % args.node))
        print(cluster.format_timeline(limit, rows=rows))
    print("\n-- final state --")
    print(cluster.summary())
    stats = cluster.network.stats
    print("\nmessages: %(sent)d sent, %(delivered)d delivered, %(dropped)d dropped, "
          "%(partitioned)d blocked by partitions" % stats)
    print("\n-- checks --")
    for key, value in report.items():
        print("  %-30s %s" % (key, value))
    print("\nsafety invariants: %s" % ("OK" if ok else "VIOLATED"))
    return 0 if ok else 1


if __name__ == "__main__":
    sys.exit(main())
