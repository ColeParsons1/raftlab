import random
import unittest

from raftlab.cluster import Cluster
from raftlab.node import FOLLOWER, LEADER, PRECANDIDATE, RaftNode
from raftlab.scenarios import ELECTION_BOUND


def pv_node(nid=1, peers=(1, 2, 3)):
    return RaftNode(nid, list(peers), random.Random(nid),
                    election_timeout=(10, 10), pre_vote=True)


def elect(c):
    used = c.run_until(lambda cl: cl.stable_leader() is not None, ELECTION_BOUND)
    assert used is not None
    return c.stable_leader()


class TestPreVoteNode(unittest.TestCase):
    def test_timeout_sends_pre_votes_without_bumping_term(self):
        n = pv_node()
        out = []
        for _ in range(10):
            out = n.tick()
        self.assertEqual(n.role, PRECANDIDATE)
        self.assertEqual(n.current_term, 0)
        self.assertEqual(n.voted_for, None)
        self.assertEqual([m["type"] for m in out], ["pre_vote", "pre_vote"])
        self.assertTrue(all(m["term"] == 1 for m in out))

    def test_pre_vote_quorum_starts_real_election(self):
        n = pv_node()
        for _ in range(10):
            n.tick()
        out = n.receive({"type": "pre_vote_reply", "src": 2, "dst": 1,
                         "term": 1, "granted": True})
        self.assertEqual(n.current_term, 1)
        self.assertEqual([m["type"] for m in out], ["request_vote"] * 2)

    def test_receiver_keeps_its_term_and_vote(self):
        n = pv_node()
        for _ in range(10):
            n.tick()  # long enough without a leader to grant
        n.role = FOLLOWER
        r = n.receive({"type": "pre_vote", "src": 2, "dst": 1, "term": 5,
                       "last_log_index": 0, "last_log_term": 0})[0]
        self.assertTrue(r["granted"])
        self.assertEqual(r["term"], 5)
        self.assertEqual(n.current_term, 0)
        self.assertIsNone(n.voted_for)

    def test_follower_with_live_leader_denies(self):
        n = pv_node()
        n.receive({"type": "append_entries", "src": 3, "dst": 1, "term": 1,
                   "prev_index": 0, "prev_term": 0, "entries": [],
                   "leader_commit": 0})
        r = n.receive({"type": "pre_vote", "src": 2, "dst": 1, "term": 2,
                       "last_log_index": 0, "last_log_term": 0})[0]
        self.assertFalse(r["granted"])
        self.assertEqual(r["term"], 1)


class TestPreVoteCluster(unittest.TestCase):
    def isolate_follower(self, pre_vote):
        c = Cluster(n=5, seed=3, pre_vote=pre_vote)
        lead = elect(c)
        lone = [x for x in c.ids if x != lead][0]
        c.isolate(lone)
        c.run(400)
        return c, lead, lone

    def test_isolated_node_inflates_term_without_pre_vote(self):
        c, lead, lone = self.isolate_follower(False)
        self.assertGreater(c.nodes[lone].current_term,
                           c.nodes[lead].current_term + 5)

    def test_isolated_node_keeps_term_with_pre_vote(self):
        c, lead, lone = self.isolate_follower(True)
        leader_term = c.nodes[lead].current_term
        self.assertEqual(c.nodes[lone].current_term, leader_term)
        c.heal()
        c.run(200)
        # the rejoining node does not depose the working leader
        self.assertEqual(c.leader(), lead)
        self.assertEqual(c.nodes[lead].current_term, leader_term)
        self.assertEqual(c.nodes[lone].leader_id, lead)
        self.assertEqual(c.violations, [])

    def test_elections_and_failover_still_work(self):
        for seed in range(6):
            c = Cluster(n=5, seed=seed, pre_vote=True)
            lead = elect(c)
            _, idx, term = c.submit("x")
            c.run(20)
            c.crash(lead)
            new = elect(c)
            self.assertNotEqual(new, lead)
            self.assertTrue(c.is_committed(idx, term))
            self.assertEqual(c.nodes[new].role, LEADER)
            self.assertEqual(c.violations, [])


if __name__ == "__main__":
    unittest.main()
