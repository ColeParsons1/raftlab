"""Tick-driven Raft cluster with a readable event timeline and live
safety-invariant checking.

Each tick the cluster

1. delivers every network message that is due (in deterministic order)
   to its live destination node and sends the replies,
2. ticks every live node in id order and sends what they emit (a node
   with a skewed clock ticks more or less often, see ``set_clock_rate``),
3. checks the Raft safety properties and records state changes.

Invariants checked every tick (violations are collected in
``cluster.violations``; a correct implementation leaves it empty):

* **Election safety** -- at most one leader per term, ever.
* **State machine safety / no overwrite** -- once an index is committed on
  any node, every node that has committed that index holds the identical
  entry, and no node's log ever changes an entry at or below its own
  commit index.
* **Leader completeness (observable form)** -- the leader of a term holds
  every entry committed in earlier terms.
* **Commit monotonicity** -- a node's commit index never moves backwards
  between restarts (a crash legitimately resets it to 0).
"""

import random
import re

from .network import Network
from .node import LEADER, RaftNode


class Cluster:
    def __init__(self, n=5, seed=0, min_latency=1, max_latency=3,
                 drop_rate=0.0, election_timeout=(15, 30),
                 heartbeat_interval=5, pre_vote=False,
                 check_quorum=False, node_class=RaftNode):
        if n < 1:
            raise ValueError("need at least one node")
        self.seed = seed
        self.pre_vote = pre_vote
        self.check_quorum = check_quorum
        master = random.Random(seed)
        self.ids = list(range(1, n + 1))
        self.network = Network(seed=master.randrange(2 ** 32),
                               min_latency=min_latency,
                               max_latency=max_latency, drop_rate=drop_rate)
        self.nodes = {}
        for nid in self.ids:
            self.nodes[nid] = node_class(
                nid, self.ids, random.Random(master.randrange(2 ** 32)),
                election_timeout=election_timeout,
                heartbeat_interval=heartbeat_interval,
                log_event=self._node_event, pre_vote=pre_vote,
                check_quorum=check_quorum)
        self.now = 0
        self.timeline = []           # (tick, text)
        self.violations = []
        self.leaders_by_term = {}    # term -> node id
        self.committed = {}          # index -> (term, command), cluster-wide
        self._clog = []              # the same entries as a list, index - 1
        self._commit_seen = {nid: 0 for nid in self.ids}
        self._crashed = set()
        self._next_cmd = 0
        self._clock_rate = {nid: 1.0 for nid in self.ids}
        self._clock_acc = {nid: 0.0 for nid in self.ids}

    # ------------------------------------------------------------------
    # timeline

    def _node_event(self, node, text):
        self.timeline.append((self.now, "node %d %s" % (node.id, text)))

    def note(self, text):
        self.timeline.append((self.now, "** " + text))

    def timeline_for(self, nid):
        """Timeline rows about node ``nid``: its own events, faults naming
        it, client writes it took, plus heals and violations."""
        own = re.compile(r"\bnode %d\b|\[[^\]]*\b%d\b[^\]]*\]|\b%d -> \d+\b|"
                         r"-> %d\b" % (nid, nid, nid, nid))
        out = []
        for t, text in self.timeline:
            if text.startswith("node "):
                if text.split()[1] == str(nid):
                    out.append((t, text))
            elif text.startswith("!!") or own.search(text) or \
                    text in ("** network healed",) or "cluster of" in text:
                out.append((t, text))
        return out

    def format_timeline(self, limit=None, rows=None):
        rows = self.timeline if rows is None else rows
        rows = rows if limit is None else rows[:limit]
        return "\n".join("t=%5d  %s" % (t, text) for t, text in rows)

    # ------------------------------------------------------------------
    # running

    def _send_all(self, msgs):
        for m in msgs:
            self.network.send(self.now, m)

    def step(self):
        self.now += 1
        for msg in self.network.deliver_due(self.now):
            node = self.nodes[msg["dst"]]
            self._send_all(node.receive(msg))
        for nid in self.ids:
            if nid in self._crashed:
                continue
            rate = self._clock_rate[nid]
            if rate == 1.0:
                self._send_all(self.nodes[nid].tick())
                continue
            self._clock_acc[nid] += rate
            while self._clock_acc[nid] >= 1.0:
                self._clock_acc[nid] -= 1.0
                self._send_all(self.nodes[nid].tick())
        self._check_invariants()

    def run(self, ticks):
        for _ in range(ticks):
            self.step()
        return self

    def run_until(self, predicate, max_ticks):
        """Step until ``predicate(cluster)`` is true; returns ticks used or None."""
        for k in range(1, max_ticks + 1):
            self.step()
            if predicate(self):
                return k
        return None

    # ------------------------------------------------------------------
    # observation

    def live(self):
        return [nid for nid in self.ids if nid not in self._crashed]

    def leaders(self):
        return [nid for nid in self.live() if self.nodes[nid].role == LEADER]

    def leader(self):
        """The live leader with the highest term, or None."""
        best = None
        for nid in self.leaders():
            if best is None or self.nodes[nid].current_term > self.nodes[best].current_term:
                best = nid
        return best

    def stable_leader(self, group=None):
        """A leader recognised by a majority of the cluster (within ``group``)."""
        group = self.live() if group is None else group
        for nid in self.leaders():
            if nid not in group:
                continue
            term = self.nodes[nid].current_term
            backers = [p for p in group if self.nodes[p].current_term == term
                       and self.nodes[p].leader_id == nid]
            if len(backers) >= len(self.ids) // 2 + 1:
                return nid
        return None

    def commit_index(self):
        return max(self.committed) if self.committed else 0

    def is_committed(self, index, term):
        e = self.committed.get(index)
        return e is not None and e[0] == term

    def summary(self):
        lines = ["node  role       term  log  commit  applied"]
        for nid in self.ids:
            n = self.nodes[nid]
            role = "DOWN" if nid in self._crashed else n.role
            lines.append("%4d  %-9s  %4d  %3d  %6d  %7d"
                         % (nid, role, n.current_term, n.last_index,
                            n.commit_index, len(n.applied)))
        return "\n".join(lines)

    # ------------------------------------------------------------------
    # client + faults

    def submit(self, command=None, node=None):
        """Send a client command to ``node`` (default: current leader).

        Returns ``(leader_id, index, term)`` when accepted, else None.
        """
        target = node if node is not None else self.leader()
        if target is None or target in self._crashed:
            return None
        if command is None:
            self._next_cmd += 1
            command = "set x=%d" % self._next_cmd
        res = self.nodes[target].client_request(command)
        if res is None:
            return None
        index, term = res
        self.timeline.append((self.now, "client -> node %d: %r at index %d "
                              "(term %d)" % (target, command, index, term)))
        return target, index, term

    def transfer(self, target):
        """Ask the current leader to hand leadership to ``target``.

        Returns True if the leader started the transfer.
        """
        lead = self.leader()
        if lead is None or target == lead or target in self._crashed:
            return False
        msgs = self.nodes[lead].transfer_leadership(target)
        if msgs is None:
            return False
        self._send_all(msgs)
        return True

    def partition(self, *groups):
        self.network.partition(*groups)
        self.note("partition %s" % " | ".join(str(g) for g in self.network.groups()))

    def isolate(self, nid):
        self.network.isolate(nid, self.ids)
        self.note("isolate node %d" % nid)

    def block(self, src, dst):
        """One-way link failure: ``src`` can no longer reach ``dst``."""
        self.network.block(src, dst)
        self.note("link %d -> %d fails (one way)" % (src, dst))

    def unblock(self, src, dst):
        self.network.unblock(src, dst)
        self.note("link %d -> %d restored" % (src, dst))

    def set_clock_rate(self, nid, rate):
        """Skew node ``nid``'s clock: it ticks ``rate`` times per cluster tick.

        ``rate=0.5`` is a clock running at half speed (slow heartbeats and
        timeouts), ``rate=3`` one running three times too fast.
        """
        if nid not in self.nodes:
            raise ValueError("no node %r" % (nid,))
        if not 0 < rate <= 10:
            raise ValueError("clock rate must be in (0, 10]")
        self._clock_rate[nid] = float(rate)
        self._clock_acc[nid] = 0.0
        self.note("node %d clock runs at %gx" % (nid, rate))

    def heal(self):
        self.network.heal()
        self.note("network healed")

    def crash(self, nid):
        self._crashed.add(nid)
        self.network.down.add(nid)
        self.note("node %d crashes" % nid)

    def restart(self, nid):
        self._crashed.discard(nid)
        self.network.down.discard(nid)
        self.nodes[nid].restart()
        self._commit_seen[nid] = 0
        self.note("node %d restarts (term %d, %d log entries kept)"
                  % (nid, self.nodes[nid].current_term,
                     self.nodes[nid].last_index))

    # ------------------------------------------------------------------
    # invariants

    def _violation(self, text):
        self.violations.append((self.now, text))
        self.timeline.append((self.now, "!! VIOLATION: " + text))

    def _check_invariants(self):
        for nid in self.ids:
            node = self.nodes[nid]
            if node.role == LEADER and nid not in self._crashed:
                prev = self.leaders_by_term.get(node.current_term)
                if prev is None:
                    self.leaders_by_term[node.current_term] = nid
                    # leader completeness: holds every committed entry
                    for idx, entry in self.committed.items():
                        if idx > node.last_index or node.log[idx].as_tuple() != entry:
                            self._violation("leader %d of term %d lacks committed "
                                            "index %d" % (nid, node.current_term, idx))
                            break
                elif prev != nid:
                    self._violation("two leaders in term %d: %d and %d"
                                    % (node.current_term, prev, nid))
            if node.commit_index < self._commit_seen[nid]:
                self._violation("node %d commit index went back from %d to %d"
                                % (nid, self._commit_seen[nid],
                                   node.commit_index))
            self._commit_seen[nid] = node.commit_index
            # every entry up to this node's commit index must match the
            # cluster-wide committed record (covers "never overwritten").
            # Entries are tuples, so the common all-equal case is one
            # C-level list comparison instead of a Python loop per index.
            k = node.commit_index
            if k > node.last_index:
                self._violation("node %d commit index beyond its log" % nid)
                continue
            known = min(k, len(self._clog))
            if node.log[1:known + 1] != self._clog[:known]:
                for idx in range(1, known + 1):
                    entry = node.log[idx].as_tuple()
                    if entry != self._clog[idx - 1]:
                        self._violation("node %d index %d holds %r but %r was "
                                        "committed" % (nid, idx, entry,
                                                       self._clog[idx - 1]))
            for idx in range(known + 1, k + 1):
                entry = node.log[idx].as_tuple()
                self.committed[idx] = entry
                self._clog.append(entry)
                if entry[1] is not None:
                    self.timeline.append(
                        (self.now, "committed index %d: %r (term %d)"
                         % (idx, entry[1], entry[0])))
