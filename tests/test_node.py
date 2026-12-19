import random
import unittest

from raftlab.node import CANDIDATE, FOLLOWER, LEADER, Entry, RaftNode


def node(nid=1, peers=(1, 2, 3)):
    return RaftNode(nid, list(peers), random.Random(nid), election_timeout=(10, 10))


class TestElectionRules(unittest.TestCase):
    def test_times_out_and_requests_votes(self):
        n = node()
        out = []
        for _ in range(10):
            out = n.tick()
        self.assertEqual(n.role, CANDIDATE)
        self.assertEqual(n.current_term, 1)
        self.assertEqual(sorted(m["dst"] for m in out), [2, 3])
        self.assertTrue(all(m["type"] == "request_vote" for m in out))

    def test_one_vote_per_term(self):
        n = node()
        req = {"type": "request_vote", "src": 2, "dst": 1, "term": 1,
               "last_log_index": 0, "last_log_term": 0}
        self.assertTrue(n.receive(req)[0]["granted"])
        req3 = dict(req, src=3)
        self.assertFalse(n.receive(req3)[0]["granted"])
        self.assertTrue(n.receive(req)[0]["granted"])  # same candidate again

    def test_denies_candidate_with_stale_log(self):
        n = node()
        n.log.append(Entry(2, "x"))
        n.current_term = 2
        req = {"type": "request_vote", "src": 2, "dst": 1, "term": 3,
               "last_log_index": 5, "last_log_term": 1}
        self.assertFalse(n.receive(req)[0]["granted"])
        self.assertEqual(n.current_term, 3)  # still adopts the higher term

    def test_majority_makes_leader_with_noop(self):
        n = node()
        for _ in range(10):
            n.tick()
        out = n.receive({"type": "vote_reply", "src": 2, "dst": 1, "term": 1,
                         "granted": True})
        self.assertEqual(n.role, LEADER)
        self.assertEqual(n.log[-1].term, 1)
        self.assertIsNone(n.log[-1].command)
        self.assertEqual(sorted(m["dst"] for m in out), [2, 3])

    def test_higher_term_forces_step_down(self):
        n = node()
        for _ in range(10):
            n.tick()
        n.receive({"type": "vote_reply", "src": 2, "dst": 1, "term": 1, "granted": True})
        n.receive({"type": "append_reply", "src": 3, "dst": 1, "term": 5,
                   "success": False, "match_index": 0, "last_index": 0})
        self.assertEqual(n.role, FOLLOWER)
        self.assertEqual(n.current_term, 5)


class TestReplicationRules(unittest.TestCase):
    def ae(self, prev_index, prev_term, entries, commit=0, term=2):
        return {"type": "append_entries", "src": 2, "dst": 1, "term": term,
                "prev_index": prev_index, "prev_term": prev_term,
                "entries": entries, "leader_commit": commit}

    def test_rejects_on_log_gap_and_accepts_after(self):
        n = node()
        r = n.receive(self.ae(3, 1, [(2, "c")]))[0]
        self.assertFalse(r["success"])
        self.assertEqual(r["last_index"], 0)
        r = n.receive(self.ae(0, 0, [(1, "a"), (1, "b"), (2, "c")], commit=2))[0]
        self.assertTrue(r["success"])
        self.assertEqual(r["match_index"], 3)
        self.assertEqual(n.commit_index, 2)
        self.assertEqual(n.applied, ["a", "b"])

    def test_conflicting_suffix_is_replaced(self):
        n = node()
        n.receive(self.ae(0, 0, [(1, "a"), (1, "x"), (1, "y")], term=1))
        n.receive(self.ae(1, 1, [(2, "b")], term=2))
        self.assertEqual([e.as_tuple() for e in n.log[1:]], [(1, "a"), (2, "b")])

    def test_stale_duplicate_does_not_truncate(self):
        n = node()
        n.receive(self.ae(0, 0, [(1, "a"), (1, "b"), (1, "c")]))
        n.receive(self.ae(0, 0, [(1, "a")]))  # delayed older message
        self.assertEqual(n.last_index, 3)

    def test_delayed_short_append_never_lowers_commit_index(self):
        n = node()
        n.receive(self.ae(0, 0, [(2, "a"), (2, "b"), (2, "c"), (2, "d")], commit=3))
        self.assertEqual(n.commit_index, 3)
        # an older one-entry message arrives late carrying a newer commit
        r = n.receive(self.ae(0, 0, [(2, "a")], commit=4))[0]
        self.assertTrue(r["success"])
        self.assertEqual(n.commit_index, 3)
        self.assertEqual(n.last_applied, 3)
        self.assertEqual(n.applied, ["a", "b", "c"])

    def test_leader_only_commits_current_term_by_counting(self):
        n = node()
        n.log.append(Entry(1, "old"))
        n.current_term = 1
        for _ in range(10):
            n.tick()                      # term 2 candidate
        n.receive({"type": "vote_reply", "src": 2, "dst": 1, "term": 2, "granted": True})
        # follower 2 confirms only the old term-1 entry
        n.receive({"type": "append_reply", "src": 2, "dst": 1, "term": 2,
                   "success": True, "match_index": 1, "last_index": 1})
        self.assertEqual(n.commit_index, 0)
        n.receive({"type": "append_reply", "src": 2, "dst": 1, "term": 2,
                   "success": True, "match_index": 2, "last_index": 2})
        self.assertEqual(n.commit_index, 2)  # no-op commits, carrying index 1
        self.assertEqual(n.applied, ["old"])

    def test_restart_keeps_persistent_state_only(self):
        n = node()
        n.receive(self.ae(0, 0, [(2, "a")], commit=1))
        n.restart()
        self.assertEqual(n.current_term, 2)
        self.assertEqual(n.last_index, 1)
        self.assertEqual(n.commit_index, 0)
        self.assertEqual(n.applied, [])
        self.assertEqual(n.role, FOLLOWER)


if __name__ == "__main__":
    unittest.main()
