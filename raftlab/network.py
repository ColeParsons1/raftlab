"""Deterministic discrete-event message bus with fault injection.

There are no threads and no wall clock.  Time is an integer tick that the
cluster advances.  ``send`` schedules a message for delivery after a random
latency drawn from the network's own seeded RNG; ``deliver_due`` pops every
message whose delivery tick has arrived, in a total order
``(deliver_tick, sequence_number)``, so a run is a pure function of its
seed and the sequence of fault-injection calls.

Faults:

* ``drop_rate``       -- probability each message is silently lost
* latency range       -- ``min_latency``..``max_latency`` ticks
* ``partition``       -- split nodes into groups; messages between groups
                         are dropped (checked at send *and* delivery time,
                         so in-flight messages die when a partition forms)
* ``isolate``         -- convenience partition: one node alone
* ``block``           -- one-way link failure: ``block(a, b)`` drops a->b
                         traffic while b->a still flows (asymmetric
                         partition); ``unblock`` restores it
* ``heal``            -- remove all partitions and blocked links
* down nodes          -- the cluster tells the bus which nodes are crashed;
                         messages to them are discarded on delivery
"""

import heapq
import random


class Network:
    def __init__(self, seed=0, min_latency=1, max_latency=3, drop_rate=0.0):
        if min_latency < 1 or max_latency < min_latency:
            raise ValueError("need 1 <= min_latency <= max_latency")
        if not 0.0 <= drop_rate < 1.0:
            raise ValueError("drop_rate must be in [0, 1)")
        self.rng = random.Random(seed)
        self.min_latency = int(min_latency)
        self.max_latency = int(max_latency)
        self.drop_rate = float(drop_rate)
        self._queue = []
        self._seq = 0
        self._group_of = {}
        self._blocked = set()      # (src, dst) one-way links that drop
        self.down = set()
        self.stats = {"sent": 0, "delivered": 0, "dropped": 0,
                      "partitioned": 0}

    # ------------------------------------------------------------------
    # topology faults

    def partition(self, *groups):
        """Split the cluster: ``partition([1, 2], [3, 4, 5])``.

        Nodes not mentioned in any group end up together in an implicit
        extra group.
        """
        self._group_of = {}
        for gi, group in enumerate(groups):
            for node in group:
                if node in self._group_of:
                    raise ValueError("node %r listed in two groups" % (node,))
                self._group_of[node] = gi

    def isolate(self, node, all_nodes):
        others = [n for n in all_nodes if n != node]
        self.partition([node], others)

    def block(self, src, dst):
        """Drop every message from ``src`` to ``dst`` (one direction only)."""
        if src == dst:
            raise ValueError("cannot block a node's link to itself")
        self._blocked.add((src, dst))

    def unblock(self, src, dst):
        self._blocked.discard((src, dst))

    def blocked_links(self):
        return sorted(self._blocked)

    def heal(self):
        self._group_of = {}
        self._blocked = set()

    @property
    def partitioned(self):
        return bool(self._group_of) or bool(self._blocked)

    def groups(self):
        """Current partition as a list of sorted node lists (empty if healed)."""
        out = {}
        for node, gi in self._group_of.items():
            out.setdefault(gi, []).append(node)
        return [sorted(v) for _, v in sorted(out.items())]

    def connected(self, a, b):
        """True if a message from ``a`` can currently reach ``b``."""
        if (a, b) in self._blocked:
            return False
        return self._group_of.get(a, -1) == self._group_of.get(b, -1)

    # ------------------------------------------------------------------
    # message flow

    def send(self, now, msg):
        """Queue ``msg`` (a dict with ``src`` and ``dst``) for later delivery."""
        self.stats["sent"] += 1
        if not self.connected(msg["src"], msg["dst"]):
            self.stats["partitioned"] += 1
            return False
        if self.drop_rate and self.rng.random() < self.drop_rate:
            self.stats["dropped"] += 1
            return False
        latency = self.rng.randint(self.min_latency, self.max_latency)
        heapq.heappush(self._queue, (now + latency, self._seq, msg))
        self._seq += 1
        return True

    def deliver_due(self, now):
        """Pop and return all messages due at or before tick ``now``."""
        out = []
        while self._queue and self._queue[0][0] <= now:
            _, _, msg = heapq.heappop(self._queue)
            if msg["dst"] in self.down:
                self.stats["dropped"] += 1
                continue
            if not self.connected(msg["src"], msg["dst"]):
                self.stats["partitioned"] += 1
                continue
            self.stats["delivered"] += 1
            out.append(msg)
        return out

    def in_flight(self):
        return len(self._queue)
