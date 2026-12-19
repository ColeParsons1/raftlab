# raftlab

Raft consensus running on a simulated, fault-injectable network with deterministic scenario tests.

## Overview

`raftlab` is a from-scratch implementation of the Raft consensus algorithm
(leader election + log replication) wired to an in-process network
simulator that you control: latency, message loss, partitions and node
crashes. There are no threads, sockets or wall clocks — the whole cluster
advances one integer tick at a time through a discrete-event message
queue, so every run is a pure function of its seed and the faults you
inject. That makes failures replayable: rerun a scenario with the same
seed and you get the identical event timeline.

While the cluster runs, a checker verifies Raft's safety properties on
every tick and records any violation in the timeline.

Pure Python 3.9 standard library.

## The hard system: safety under fault injection

The core engine of raftlab is the **safety checker** embedded in the
cluster runner (`raftlab/cluster.py`). A Raft implementation that works
on a quiet network is easy; the hard problem is **safety under fault
injection** — partitions, message loss, latency and crashes, at scale —
and raftlab answers it by checking Raft's invariants **after every tick**
of every scenario:

- **Election safety**: at most one leader per term.
- **State machine safety**: an entry that any node has committed is never
  different on any node, any tick later (committed entries never change).
- **Leader completeness**: every new leader's log already holds every
  entry the cluster has committed.
- **Commit monotonicity**: a node's commit index never moves backwards
  except when it restarts.

Any violation is recorded in the timeline with the tick it happened, so a
failure is replayable: the whole cluster is a pure function of its seed,
so rerunning the same scenario reproduces the identical event stream. A
run exits non-zero if any invariant broke, and a test plants deliberate
violations to prove the checker actually detects them.

**Scored by** the scenario test suite. Measured on this repository
(macOS, Python 3.9):

```
$ python3 -m unittest discover -s tests
Ran 72 tests in 6.8s   OK
```

That suite drives well over a hundred seeded cluster runs — every
scenario across several seeds, with and without PreVote and CheckQuorum,
on 3- to 9-node clusters, a 10-seed election-bound sweep, and a batch of
random fault schedules from the fuzzer — with the churn scenarios alone covering
1,500–2,000 ticks per seed of randomized crashes, partitions and 2%
message loss, all with zero violations. The stock 5-node CLI churn run
covers 3,000 ticks, 6,093 messages, 253 writes committed through 9
crashes and 12 partitions; the same scenario on a 9-node cluster commits
272 writes over 13,603 messages, again with `safety invariants: OK`.
Election runs complete in ~0.1 s, which is what keeps whole-scenario
regression affordable.

Scale it must handle: 5-node clusters by default and up to 9 nodes
(verified above) across thousands of ticks; larger clusters and longer
runs are the roadmap's center of gravity below.

## Features implemented

- **Network** (`raftlab/network.py`)
  - discrete-event bus ordered by `(delivery_tick, sequence)`; seeded latency
    in `[min_latency, max_latency]` ticks
  - random drops (`drop_rate`), partitions into arbitrary groups (applied at
    send time *and* to messages already in flight), `isolate`, `heal`
  - one-way link failures (`block(src, dst)` / `unblock`) for asymmetric
    partitions where a node can hear but not be heard
  - crashed nodes silently lose their inbound mail
  - counters for sent / delivered / dropped / partition-blocked messages
- **Raft node** (`raftlab/node.py`) — a pure state machine: `tick()` and
  `receive(msg)` return outgoing messages
  - follower / candidate / leader roles, terms, randomized election
    timeouts (15–30 ticks), heartbeats every 5 ticks
  - RequestVote with the "candidate log at least as up-to-date" rule, one
    vote per term
  - AppendEntries with prev-index/term consistency check, conflict
    truncation, batched catch-up streaming and fast next-index back-off from
    the follower's hint
  - commit-index advancement only for current-term entries (Raft §5.4.2),
    plus a leader no-op on election so older entries commit promptly
  - crash/restart that keeps only persistent state (term, vote, log);
    the state machine is rebuilt from the log as commits are relearned
  - optional PreVote (`RaftNode(..., pre_vote=True)` /
    `Cluster(pre_vote=True)`): a timed-out node first asks peers whether it
    could win, without bumping its term; peers that heard from a leader
    within the minimum election timeout refuse, so a node cut off from the
    cluster keeps its term and does not depose the leader when it returns
  - leadership transfer (`transfer_leadership(target)` /
    `Cluster.transfer(target)`): the leader stops taking writes, brings the
    target up to date, then sends TimeoutNow so it starts an election at
    once; a transfer that has not finished within an election timeout is
    abandoned and writes resume
  - optional CheckQuorum (`check_quorum=True`): a leader that has not heard
    from a majority within one maximum election timeout steps down, so a
    leader stranded in a minority stops accepting writes that cannot commit
- **Cluster** (`raftlab/cluster.py`)
  - tick-driven runner, client `submit`, `partition` / `isolate` / `heal` /
    `crash` / `restart`
  - human-readable timeline: elections, leadership, client writes,
    commits, truncations, faults
  - clock-skew injection: `set_clock_rate(node, rate)` makes one node tick
    `rate` times per cluster tick (0.5 = half-speed clock with slow
    heartbeats and timeouts, 3 = a clock running three times too fast)
  - live invariant checks: election safety (≤ 1 leader per term), state
    machine safety / committed entries never overwritten, leader
    completeness
- **Scenarios** (`raftlab/scenarios.py`): `election`, `partition`, `heal`,
  `oneway` (a follower that can send but not receive), `transfer`
  (leadership handed to a chosen follower), `churn` (randomized crashes, restarts, partitions, 2% message loss and
  client load for 3000 ticks)
- **CLI**: `python3 -m raftlab --scenario election|partition|heal|oneway|transfer|churn --seed 7 [--prevote] [--checkquorum]`

## Requirements

- Python 3.9+ (tested on 3.9.6), no third-party packages

## Running

```
$ python3 -m raftlab --scenario election --seed 7
== raftlab scenario 'election', seed 7, 5 nodes, 88 ticks ==

-- timeline (6 of 6 events) --
t=    0  ** cluster of 5 nodes boots; everyone is a follower
t=   20  node 4 times out, starts election for term 1
t=   24  node 4 becomes LEADER for term 1 with votes [2, 4, 5]
t=   45  ** node 4 crashes
t=   60  node 3 times out, starts election for term 2
t=   66  node 3 becomes LEADER for term 2 with votes [1, 2, 3]

-- final state --
node  role       term  log  commit  applied
   1  follower      2    2       2        0
   2  follower      2    2       2        0
   3  leader        2    2       2        0
   4  DOWN          1    1       1        0
   5  follower      2    2       2        0

messages: 90 sent, 77 delivered, 10 dropped, 0 blocked by partitions

-- checks --
  first_leader                   4
  ticks_to_first_leader          25
  second_leader                  3
  ticks_to_reelection            23
  leader_within_bound            True
  violations                     0

safety invariants: OK
```

(The 10 "dropped" messages were addressed to the crashed node.)

The partition scenario cuts the leader off in the largest group that is
still a minority ((n - 1) // 2 nodes: the leader and one follower on 5
nodes, the leader alone on 3 or 4). The majority side elects node 3 and commits its writes; the three writes the
stranded old leader accepted are never committed and get truncated when the
network heals:

```
$ python3 -m raftlab --scenario partition --seed 7
== raftlab scenario 'partition', seed 7, 5 nodes, 238 ticks ==

-- timeline (28 of 28 events) --
t=   20  node 4 times out, starts election for term 1
t=   24  node 4 becomes LEADER for term 1 with votes [2, 4, 5]
t=   25  client -> node 4: 'pre-0' at index 2 (term 1)
...
t=   54  ** partition [1, 4] | [2, 3, 5]
t=   54  client -> node 4: 'lost-0' at index 5 (term 1)
t=   56  client -> node 4: 'lost-1' at index 6 (term 1)
t=   58  client -> node 4: 'lost-2' at index 7 (term 1)
t=   65  node 3 times out, starts election for term 2
t=   70  node 3 becomes LEADER for term 2 with votes [2, 3, 5]
t=   73  client -> node 3: 'maj-0' at index 6 (term 2)
...
t=   92  committed index 10: 'maj-4' (term 2)
t=  118  ** network healed
t=  122  node 1 drops 3 conflicting entries from index 5
t=  122  node 4 steps down (term 2)
t=  122  node 4 drops 3 conflicting entries from index 5
...
-- checks --
  old_leader                     4
  minority                       [4, 1]
  new_leader                     3
  writes_committed_by_majority   5
  majority_writes_survive_heal   True
  stranded_writes_committed      0
  logs_converged                 True
  violations                     0

safety invariants: OK
```

The heal scenario isolates a follower while 40 writes commit, then heals:

```
$ python3 -m raftlab --scenario heal --seed 7 --timeline 0
...
-- checks --
  lagging_node                   1
  lagger_commit_before_heal      3
  cluster_commit_before_heal     43
  ticks_to_catch_up              37
  caught_up                      True
  identical_log                  True
  writes_committed               40
  violations                     0
```

The churn scenario is the stress test:

```
$ python3 -m raftlab --scenario churn --seed 7 --timeline 0
== raftlab scenario 'churn', seed 7, 5 nodes, 3201 ticks ==

-- final state --
node  role       term  log  commit  applied
   1  follower     71  264     264      253
   2  follower     71  264     264      253
   3  follower     71  264     264      253
   4  leader       71  264     264      253
   5  follower     71  264     264      253

messages: 6093 sent, 5275 delivered, 330 dropped, 486 blocked by partitions

-- checks --
  ticks                          3000
  crashes                        9
  partitions                     12
  writes_accepted                253
  writes_committed               253
  terms_with_leader              11
  final_commit_index             264
  logs_converged                 True
  violations                     0

safety invariants: OK
```

With `--prevote` every node runs PreVote. On the same seed the churn run
needs 4 leader terms instead of 11 and every node ends on term 5 instead
of 71, because nodes stranded by partitions no longer bump their terms:

```
$ python3 -m raftlab --scenario churn --seed 7 --prevote --timeline 0
== raftlab scenario 'churn', seed 7, 5 nodes, prevote, 3201 ticks ==

-- final state --
node  role       term  log  commit  applied
   1  follower      5  275     275      271
   2  follower      5  275     275      271
   3  leader        5  275     275      271
   4  follower      5  275     275      271
   5  follower      5  275     275      271
...
  terms_with_leader              4
...
safety invariants: OK
```

The oneway scenario fails every link *into* one follower, which can still
send. It never hears a heartbeat, so it keeps starting elections; without
PreVote each higher term it broadcasts deposes the working leader, while
with PreVote its requests are refused and nothing is disrupted:

```
$ python3 -m raftlab --scenario oneway --seed 7 --timeline 0
...
-- checks --
  deaf_node                      1
  leader_before                  4
  elections_during_fault         6
  terms_added_during_fault       18
  writes_accepted                66
  writes_committed               65
  logs_converged                 True
  violations                     0

$ python3 -m raftlab --scenario oneway --seed 7 --prevote --timeline 0
...
-- checks --
  deaf_node                      1
  leader_before                  4
  elections_during_fault         0
  terms_added_during_fault       0
  writes_accepted                100
  writes_committed               100
  logs_converged                 True
  violations                     0
```

The transfer scenario hands leadership to the highest-numbered follower.
The new leader is in place 4 ticks after the request, with no election
timeout waited and all 10 writes committed:

```
$ python3 -m raftlab --scenario transfer --seed 7 --timeline -1
...
t=   40  node 4 transfers leadership to 5
t=   41  node 5 gets TimeoutNow from 4
t=   41  node 5 times out, starts election for term 2
t=   42  node 4 steps down (term 2)
t=   44  node 5 becomes LEADER for term 2 with votes [1, 2, 5]
...
  ticks_to_new_leader            7
  new_leader                     5
  writes_committed               10
  writes_accepted                10
  violations                     0
```

`--checkquorum` makes a stranded leader give up. In the partition scenario
the old leader, cut off at t=54, steps down 29 ticks later instead of
leading its minority until the heal:

```
$ python3 -m raftlab --scenario partition --seed 7 --checkquorum --timeline -1
== raftlab scenario 'partition', seed 7, 5 nodes, checkquorum, 238 ticks ==
...
t=   54  ** partition [1, 4] | [2, 3, 5]
...
t=   70  node 3 becomes LEADER for term 2 with votes [2, 3, 5]
...
t=   83  node 4 steps down: heard from only 1 of 4 peers (check quorum)
...
safety invariants: OK
```

Long soak runs are cheap because the checker compares each node's
committed log prefix with the cluster record in one C-level list
comparison (log entries are tuples). A 9-node, 10,000-tick churn run went
from 30–35 s to about 3 s, and the stock 3,000-tick run from 2.1 s to
0.5 s, with byte-identical output:

```
$ python3 -m raftlab --scenario churn --nodes 9 --ticks 10000 --timeline 0
...
messages: 43819 sent, 38013 delivered, 2255 dropped, 3548 blocked by partitions

-- checks --
  ticks                          10000
  crashes                        39
  partitions                     38
  writes_accepted                966
  writes_committed               935
  terms_with_leader              37
  final_commit_index             972
  logs_converged                 True
  violations                     0

safety invariants: OK
```

Options: `--nodes N` (default 5, allowed 3–25: every scenario takes a node
down and still needs a majority), `--seed S`, `--ticks T` (length of the
fault phase for `churn`, default 3000, and `oneway`, default 400),
`--timeline K` (print the
first K events; `-1` for all, `0` for none). `--drop-rate P` adds random message loss to any scenario (default 0, churn
0.02); every scenario stays safe and meets its checks at 5% loss on seeds
1, 7 and 13, e.g. `python3 -m raftlab --scenario heal --drop-rate 0.05`
still catches the lagging node up with all 40 writes committed.
`--node N` narrows the timeline to one node's story (its own events, faults
naming it, writes it took, heals and violations):

```
$ python3 -m raftlab --scenario partition --seed 7 --node 1 --timeline -1
== raftlab scenario 'partition', seed 7, 5 nodes, 238 ticks ==

-- timeline (3 of 3 events about node 1) --
t=   54  ** partition [1, 4] | [2, 3, 5]
t=  118  ** network healed
t=  122  node 1 drops 3 conflicting entries from index 5
...
```

`--json` prints one JSON object instead of
text (`--timeline` still limits the events). The exit status is non-zero
if any safety invariant was violated.

```
$ python3 -m raftlab --scenario election --seed 7 --json --timeline 2
{
  "scenario": "election",
  "seed": 7,
  "nodes": 5,
  "pre_vote": false,
  "check_quorum": false,
  "ticks": 88,
  "report": {
    "first_leader": 4,
    "ticks_to_first_leader": 25,
...
  "messages": {
    "sent": 90,
    "delivered": 77,
    "dropped": 10,
    "partitioned": 0
  },
  "violations": [],
  "timeline": [
    {
      "tick": 0,
      "text": "** cluster of 5 nodes boots; everyone is a follower"
    },
...
  "safe": true
}
```

## Fuzzing fault schedules

`raftlab.fuzz` draws random fault schedules (crashes, restarts,
partitions, heals, one-way link failures, clock skew), replays each
against a fresh cluster under steady client load with every invariant
checked on every tick, then heals everything and lets it settle. Any
sub-list of a schedule is itself a valid schedule (events that make no
sense on replay are skipped), and a failing run replays exactly from its
seed and schedule.

```
$ python3 -m raftlab.fuzz --runs 50 --seed 1
fuzzed 50 schedules (5 nodes, 600 ticks, 30 fault events each): 0 failing

$ python3 -m raftlab.fuzz --runs 50 --seed 1 --prevote --checkquorum --drop-rate 0.02
fuzzed 50 schedules (5 nodes, 600 ticks, 30 fault events each): 0 failing
```

To prove it bites, `--bug careless-vote` runs nodes that grant votes
without the up-to-date-log check. `--shrink` then delta-debugs the first
failing schedule down to a 1-minimal reproducer (dropping any one event
makes it pass); here 30 fault events shrink to a single partition:

```
$ python3 -m raftlab.fuzz --runs 10 --bug careless-vote --shrink
fuzzed 10 schedules (5 nodes, 600 ticks, 30 fault events each): 4 failing

run seed 271041745: 2 violations, first at t=109: leader 1 of term 5 lacks committed index 5
...
shrunk run seed 271041745 from 30 to 1 fault events:
  t=36   partition ((2, 3, 5), (1, 4))
  -> t=614: leader 4 of term 31 lacks committed index 5
```

Options: `--runs`, `--seed`, `--nodes`, `--ticks`, `--events`,
`--drop-rate`, `--prevote`, `--checkquorum`, `--bug careless-vote`,
`--shrink`; the exit status is 1 if any schedule failed.

A known coverage gap: a node that commits earlier-term entries by
counting replicas (the Figure 8 bug Raft section 5.4.2 prevents) was not
caught in 100 schedules even at 10% message loss, because each new
leader's no-op entry masks it almost always. Reaching it needs targeted
schedules rather than uniform random faults.

## Library use

```python
from raftlab.cluster import Cluster

c = Cluster(n=5, seed=1, drop_rate=0.05)
c.run_until(lambda cl: cl.stable_leader() is not None, max_ticks=150)
leader, index, term = c.submit("set x=1")
c.isolate(leader)                 # cut the leader off
c.run(100)                        # the rest elect a new leader
c.heal()
c.run(100)
print(c.is_committed(index, term), c.violations)
print(c.format_timeline())
```

## Tests

```
$ python3 -m unittest discover -s tests -v
...
Ran 72 tests in 6.787s

OK
```

Covered: network latency bounds, determinism, drop rate, partitions
(including in-flight messages) and crashed destinations; node-level Raft
rules (vote once per term, stale-log vote denial, step-down on higher
term, log-gap rejection, conflict truncation, stale duplicate
AppendEntries, current-term-only commit, restart semantics); a leader is
elected within 150 ticks for 10 seeds; majority-committed writes survive a
minority partition while minority writes never commit; a lagging node
catches up to the identical log after healing; churn runs never overwrite
committed entries and converge; at most one leader per term; the
invariant checker actually catches planted violations (two leaders,
overwritten entries, commit-index regression); and whole-scenario
determinism. Later additions cover: delayed shorter AppendEntries never
lowering a follower's commit index; the partition scenario on 3–7 nodes;
PreVote (no term inflation by isolated or deaf nodes, failover still
works); CheckQuorum (stranded leaders step down, healthy ones never do);
one-way link failures and clock skew; leadership transfer to up-to-date,
lagging and unreachable targets; the fuzzer finding, replaying and
shrinking a planted vote bug; 7- and 9-node scenario suites; and CLI
validation, `--ticks` and `--json`.

## Roadmap

Future work is dominated by attacking the safety checker with harder
faults and bigger clusters, not by new features:

- **smarter fuzzing**: the random fuzzer and shrinker exist
  (`raftlab.fuzz`); next is coverage-guided schedule search that can
  reach rare interleavings such as Raft's Figure 8
- **scale budgets**: 7- and 9-node suites now run in the tests
  (`tests/test_scale.py`); next is tracking per-run tick and message
  budgets over time so regressions in election speed show up
- log compaction with snapshots and InstallSnapshot, and cluster
  membership changes via joint consensus — both new code paths the
  invariant checker must cover before they land

## License

MIT — see [LICENSE](LICENSE).
