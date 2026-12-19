"""A single Raft server (Ongaro & Ousterhout, "In Search of an
Understandable Consensus Algorithm", 2014).

The node is a pure state machine driven by two inputs:

* ``tick()``         -- one unit of logical time has passed
* ``receive(msg)``   -- a message arrived from the network

Both return a list of outgoing messages (plain dicts) for the cluster to
hand to the network.  The node never touches the network or a clock
directly, which keeps every run deterministic and replayable.

Implemented: follower / candidate / leader roles, terms, randomized
election timeouts, RequestVote with the up-to-date-log check,
AppendEntries log replication with consistency check and fast back-off,
commit-index advancement restricted to current-term entries (Raft section
5.4.2), a no-op entry on election so earlier-term entries commit promptly,
crash/restart that keeps only the persistent state (term, vote, log), and
optional PreVote (Raft thesis section 9.6): with ``pre_vote=True`` a node
that times out first asks whether it *could* win before it bumps its term,
so a node cut off from the cluster no longer inflates terms and disrupts
the leader when it reconnects.  Optional CheckQuorum (``check_quorum=True``)
makes a leader step down when it has not heard from a majority within an
election timeout, so a leader stranded in a minority stops accepting
writes that can never commit.  Leadership transfer (thesis section 3.10):
``transfer_leadership(target)`` stops new writes, brings ``target`` up to
date and then tells it to start an election at once (TimeoutNow).

Log indices are 1-based; ``log[0]`` is a sentinel entry with term 0.
"""

from collections import namedtuple

FOLLOWER = "follower"
CANDIDATE = "candidate"
PRECANDIDATE = "precandidate"
LEADER = "leader"

NOOP = None  # command value of the leader's no-op entry


class Entry(namedtuple("Entry", "term command")):
    """An immutable log entry.  Being a tuple, entries compare by value, so
    the cluster's safety checker can compare whole log prefixes in C."""

    __slots__ = ()

    def as_tuple(self):
        return (self.term, self.command)

    def __repr__(self):
        return "Entry(%d, %r)" % (self.term, self.command)


class RaftNode:
    def __init__(self, node_id, peers, rng, election_timeout=(15, 30),
                 heartbeat_interval=5, max_batch=16, log_event=None,
                 pre_vote=False, check_quorum=False):
        self.id = node_id
        self.peers = sorted(p for p in peers if p != node_id)
        self.rng = rng
        self.election_timeout = election_timeout
        self.heartbeat_interval = heartbeat_interval
        self.max_batch = max_batch
        self.pre_vote = pre_vote
        self.check_quorum = check_quorum
        self._log_event = log_event or (lambda node, text: None)

        # persistent state
        self.current_term = 0
        self.voted_for = None
        self.log = [Entry(0, NOOP)]

        self._reset_volatile()

    def _reset_volatile(self):
        self.role = FOLLOWER
        self.leader_id = None
        self.commit_index = 0
        self.last_applied = 0
        self.applied = []          # state machine: applied commands, in order
        self.votes = set()
        self.pre_votes = set()
        self.next_index = {}
        self.match_index = {}
        self._elapsed = 0
        self._timeout = self._draw_timeout()
        self._since_heartbeat = 0
        self._heard = set()        # peers heard from this quorum window
        self._quorum_elapsed = 0
        self._transfer_to = None   # leadership transfer target, if any
        self._transfer_elapsed = 0

    # ------------------------------------------------------------------
    # helpers

    def _draw_timeout(self):
        lo, hi = self.election_timeout
        return self.rng.randint(lo, hi)

    @property
    def last_index(self):
        return len(self.log) - 1

    @property
    def last_term(self):
        return self.log[-1].term

    def quorum(self):
        return (len(self.peers) + 1) // 2 + 1

    def _msg(self, dst, kind, **fields):
        fields.update(type=kind, src=self.id, dst=dst, term=self.current_term)
        return fields

    def _event(self, text):
        self._log_event(self, text)

    def _become_follower(self, term, leader=None):
        if term > self.current_term:
            self.current_term = term
            self.voted_for = None
        was = self.role
        self.role = FOLLOWER
        self.leader_id = leader
        self.votes = set()
        self.pre_votes = set()
        self._transfer_to = None
        if was == LEADER:
            self._event("steps down (term %d)" % self.current_term)

    def _reset_election_timer(self):
        self._elapsed = 0
        self._timeout = self._draw_timeout()

    # ------------------------------------------------------------------
    # inputs

    def tick(self):
        if self.role == LEADER:
            if self._transfer_to is not None:
                self._transfer_elapsed += 1
                if self._transfer_elapsed >= self.election_timeout[1]:
                    self._event("abandons leadership transfer to %s"
                                % self._transfer_to)
                    self._transfer_to = None
            if self.check_quorum:
                self._quorum_elapsed += 1
                if self._quorum_elapsed >= self.election_timeout[1]:
                    if len(self._heard) + 1 < self.quorum():
                        self._event("steps down: heard from only %d of %d "
                                    "peers (check quorum)"
                                    % (len(self._heard), len(self.peers)))
                        self.role = FOLLOWER
                        self.leader_id = None
                        self._reset_election_timer()
                        return []
                    self._heard = set()
                    self._quorum_elapsed = 0
            self._since_heartbeat += 1
            if self._since_heartbeat >= self.heartbeat_interval:
                return self._broadcast_append()
            return []
        self._elapsed += 1
        if self._elapsed >= self._timeout:
            if self.pre_vote:
                return self._start_pre_vote()
            return self._start_election()
        return []

    def receive(self, msg):
        term = msg["term"]
        # PreVote traffic carries a *proposed* term; seeing it must not make
        # anyone adopt that term (that is the whole point of PreVote).
        proposed = msg["type"] == "pre_vote" or (
            msg["type"] == "pre_vote_reply" and msg["granted"])
        if term > self.current_term and not proposed:
            self._become_follower(term)
        handler = getattr(self, "_on_" + msg["type"])
        return handler(msg)

    def client_request(self, command):
        """Append ``command`` if leader; returns (index, term) or None."""
        if self.role != LEADER or self._transfer_to is not None:
            return None
        self.log.append(Entry(self.current_term, command))
        self.match_index[self.id] = self.last_index
        if not self.peers:
            self._advance_commit()  # a lone node is its own majority
        return self.last_index, self.current_term

    def transfer_leadership(self, target):
        """Hand leadership to ``target``; returns messages, or None if refused."""
        if self.role != LEADER or target not in self.peers:
            return None
        self._transfer_to = target
        self._transfer_elapsed = 0
        self._event("transfers leadership to %s" % target)
        if self.match_index.get(target, 0) >= self.last_index:
            return [self._msg(target, "timeout_now")]
        return [self._append_for(target)]

    def _on_timeout_now(self, msg):
        if msg["term"] != self.current_term or self.role == LEADER:
            return []
        self._event("gets TimeoutNow from %s" % msg["src"])
        return self._start_election()  # skips PreVote on purpose

    # ------------------------------------------------------------------
    # elections

    def _start_election(self):
        self.role = CANDIDATE
        self.current_term += 1
        self.voted_for = self.id
        self.votes = {self.id}
        self.leader_id = None
        self._reset_election_timer()
        self._event("times out, starts election for term %d"
                    % self.current_term)
        if len(self.votes) >= self.quorum():  # single-node cluster
            return self._become_leader()
        return [self._msg(p, "request_vote", last_log_index=self.last_index,
                          last_log_term=self.last_term) for p in self.peers]

    def _start_pre_vote(self):
        self.role = PRECANDIDATE
        self.leader_id = None
        self.pre_votes = {self.id}
        self._reset_election_timer()
        if len(self.pre_votes) >= self.quorum():
            return self._start_election()
        out = []
        for p in self.peers:
            m = self._msg(p, "pre_vote", last_log_index=self.last_index,
                          last_log_term=self.last_term)
            m["term"] = self.current_term + 1
            out.append(m)
        return out

    def _on_pre_vote(self, msg):
        # Grant only if the candidate's log is up to date and we have not
        # heard from a live leader within the minimum election timeout.
        heard_leader = self.role == LEADER or (
            self.leader_id is not None
            and self._elapsed < self.election_timeout[0])
        up_to_date = (msg["last_log_term"], msg["last_log_index"]) >= \
            (self.last_term, self.last_index)
        granted = msg["term"] > self.current_term and up_to_date and \
            not heard_leader
        reply = self._msg(msg["src"], "pre_vote_reply", granted=granted)
        if granted:
            reply["term"] = msg["term"]
        return [reply]

    def _on_pre_vote_reply(self, msg):
        if self.role != PRECANDIDATE or not msg["granted"] or \
                msg["term"] != self.current_term + 1:
            return []
        self.pre_votes.add(msg["src"])
        if len(self.pre_votes) >= self.quorum():
            return self._start_election()
        return []

    def _on_request_vote(self, msg):
        granted = False
        if msg["term"] == self.current_term and self.voted_for in (None, msg["src"]):
            up_to_date = (msg["last_log_term"], msg["last_log_index"]) >= \
                (self.last_term, self.last_index)
            if up_to_date:
                granted = True
                self.voted_for = msg["src"]
                self._reset_election_timer()
        return [self._msg(msg["src"], "vote_reply", granted=granted)]

    def _on_vote_reply(self, msg):
        if self.role != CANDIDATE or msg["term"] != self.current_term:
            return []
        if msg["granted"]:
            self.votes.add(msg["src"])
            if len(self.votes) >= self.quorum():
                return self._become_leader()
        return []

    def _become_leader(self):
        self.role = LEADER
        self.leader_id = self.id
        self._event("becomes LEADER for term %d with votes %s"
                    % (self.current_term, sorted(self.votes)))
        self.log.append(Entry(self.current_term, NOOP))
        self.next_index = {p: self.last_index for p in self.peers}
        self.match_index = {p: 0 for p in self.peers}
        self.match_index[self.id] = self.last_index
        self._heard = set()
        self._quorum_elapsed = 0
        if not self.peers:
            self._advance_commit()
        return self._broadcast_append()

    # ------------------------------------------------------------------
    # replication

    def _append_for(self, peer):
        nxt = self.next_index[peer]
        prev = nxt - 1
        entries = [e.as_tuple() for e in self.log[nxt:nxt + self.max_batch]]
        return self._msg(peer, "append_entries", prev_index=prev,
                         prev_term=self.log[prev].term, entries=entries,
                         leader_commit=self.commit_index)

    def _broadcast_append(self):
        self._since_heartbeat = 0
        return [self._append_for(p) for p in self.peers]

    def _on_append_entries(self, msg):
        if msg["term"] < self.current_term:
            return [self._msg(msg["src"], "append_reply", success=False,
                              match_index=0, last_index=self.last_index)]
        # valid leader for this term
        if self.role != FOLLOWER or self.leader_id != msg["src"]:
            if self.role == CANDIDATE:
                self._event("sees leader %s, returns to follower" % msg["src"])
            self._become_follower(msg["term"], leader=msg["src"])
        self.leader_id = msg["src"]
        self._reset_election_timer()

        prev = msg["prev_index"]
        if prev > self.last_index or self.log[prev].term != msg["prev_term"]:
            return [self._msg(msg["src"], "append_reply", success=False,
                              match_index=0,
                              last_index=min(self.last_index, prev - 1))]
        idx = prev
        for term, command in msg["entries"]:
            idx += 1
            if idx <= self.last_index:
                if self.log[idx].term == term:
                    continue
                if idx <= self.commit_index:
                    raise AssertionError("node %s asked to overwrite committed "
                                         "index %d" % (self.id, idx))
                self._event("drops %d conflicting entries from index %d"
                            % (self.last_index - idx + 1, idx))
                del self.log[idx:]  # conflict: drop it and everything after
            self.log.append(Entry(term, command))
        match = prev + len(msg["entries"])
        # A delayed, shorter AppendEntries can arrive after a longer one, so
        # ``match`` may be below what this node already committed: the
        # commit index must only ever move forward.
        new_commit = min(msg["leader_commit"], match)
        if new_commit > self.commit_index:
            self.commit_index = new_commit
            self._apply()
        return [self._msg(msg["src"], "append_reply", success=True,
                          match_index=match, last_index=self.last_index)]

    def _on_append_reply(self, msg):
        if self.role != LEADER or msg["term"] != self.current_term:
            return []
        peer = msg["src"]
        self._heard.add(peer)
        if msg["success"]:
            if msg["match_index"] > self.match_index.get(peer, 0):
                self.match_index[peer] = msg["match_index"]
            self.next_index[peer] = max(self.next_index[peer],
                                        msg["match_index"] + 1)
            self._advance_commit()
            if self.next_index[peer] <= self.last_index:
                return [self._append_for(peer)]  # keep streaming the backlog
            if peer == self._transfer_to and \
                    self.match_index[peer] >= self.last_index:
                return [self._msg(peer, "timeout_now")]
            return []
        # back off quickly using the follower's hint, then retry
        self.next_index[peer] = max(1, min(self.next_index[peer] - 1,
                                           msg["last_index"] + 1))
        return [self._append_for(peer)]

    def _advance_commit(self):
        for n in range(self.last_index, self.commit_index, -1):
            if self.log[n].term != self.current_term:
                break  # only current-term entries commit by counting
            count = sum(1 for m in self.match_index.values() if m >= n)
            if count >= self.quorum():
                self.commit_index = n
                self._apply()
                break

    def _apply(self):
        while self.last_applied < self.commit_index:
            self.last_applied += 1
            cmd = self.log[self.last_applied].command
            if cmd is not NOOP:
                self.applied.append(cmd)

    # ------------------------------------------------------------------
    # crash / restart

    def restart(self):
        """Recover after a crash: persistent state survives, volatile resets."""
        self._reset_volatile()

    def committed_log(self):
        return [e.as_tuple() for e in self.log[1:self.commit_index + 1]]
