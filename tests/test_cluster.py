import unittest

from raftlab.cluster import Cluster
from raftlab.node import LEADER, Entry


class TestCluster(unittest.TestCase):
    def test_leader_elected_in_bounded_ticks(self):
        for seed in range(10):
            c = Cluster(n=5, seed=seed)
            used = c.run_until(lambda cl: cl.stable_leader() is not None, 150)
            self.assertIsNotNone(used, "seed %d elected no leader" % seed)
            self.assertLessEqual(used, 150)
            self.assertEqual(len(c.leaders()), 1)

    def test_writes_commit_and_apply_everywhere(self):
        c = Cluster(n=3, seed=2)
        c.run_until(lambda cl: cl.stable_leader() is not None, 150)
        accepted = [c.submit("w%d" % i) for i in range(5)]
        c.run(40)
        for _, idx, term in accepted:
            self.assertTrue(c.is_committed(idx, term))
        for n in c.nodes.values():
            self.assertEqual(n.applied, ["w0", "w1", "w2", "w3", "w4"])
        self.assertEqual(c.violations, [])

    def test_single_node_cluster(self):
        c = Cluster(n=1, seed=0)
        c.run(40)
        self.assertEqual(c.leader(), 1)
        _, idx, term = c.submit("solo")
        c.run(1)
        self.assertTrue(c.is_committed(idx, term))

    def test_minority_cannot_commit(self):
        c = Cluster(n=5, seed=4)
        c.run_until(lambda cl: cl.stable_leader() is not None, 150)
        lead = c.leader()
        others = [x for x in c.ids if x != lead]
        c.partition([lead, others[0]], others[1:])
        res = c.submit("doomed", node=lead)
        c.run(100)
        self.assertFalse(c.is_committed(res[1], res[2]))

    def test_checker_detects_two_leaders_in_a_term(self):
        c = Cluster(n=3, seed=1)
        c.run_until(lambda cl: cl.stable_leader() is not None, 150)
        lead = c.leader()
        other = [x for x in c.ids if x != lead][0]
        rogue = c.nodes[other]
        rogue.role = LEADER
        rogue.current_term = c.nodes[lead].current_term
        c._check_invariants()
        self.assertTrue(any("two leaders" in v for _, v in c.violations))

    def test_checker_detects_overwritten_committed_entry(self):
        c = Cluster(n=3, seed=1)
        c.run_until(lambda cl: cl.stable_leader() is not None, 150)
        c.submit("keep")
        c.run(30)
        idx = c.commit_index()
        victim = c.nodes[c.ids[0]]
        victim.log[idx] = Entry(99, "evil")
        c._check_invariants()
        self.assertTrue(any("was committed" in v for _, v in c.violations))

    def test_checker_detects_commit_index_regression(self):
        c = Cluster(n=3, seed=1)
        c.run_until(lambda cl: cl.stable_leader() is not None, 150)
        c.submit("a")
        c.submit("b")
        c.run(30)
        victim = c.nodes[c.ids[0]]
        self.assertGreaterEqual(victim.commit_index, 2)
        victim.commit_index = 1
        c._check_invariants()
        self.assertTrue(any("went back" in v for _, v in c.violations))

    def test_restart_resets_commit_tracking_without_violation(self):
        c = Cluster(n=3, seed=1)
        c.run_until(lambda cl: cl.stable_leader() is not None, 150)
        c.submit("a")
        c.run(30)
        follower = [x for x in c.ids if x != c.leader()][0]
        c.crash(follower)
        c.run(5)
        c.restart(follower)
        c.run(30)
        self.assertEqual(c.violations, [])

    def test_leader_that_cannot_send_is_replaced(self):
        # the leader still hears everyone but its outbound links fail:
        # followers time out and elect someone else, safely
        c = Cluster(n=5, seed=6)
        c.run_until(lambda cl: cl.stable_leader() is not None, 150)
        lead = c.leader()
        for x in c.ids:
            if x != lead:
                c.block(lead, x)
        c.run(150)
        new = c.stable_leader()
        self.assertIsNotNone(new)
        self.assertNotEqual(new, lead)
        _, idx, term = c.submit("after")
        c.run(40)
        self.assertTrue(c.is_committed(idx, term))
        self.assertIn("link %d -> %d fails (one way)" % (lead, c.ids[0] if c.ids[0] != lead else c.ids[1]),
                      c.format_timeline())
        self.assertEqual(c.violations, [])

    def test_timeline_is_readable(self):
        c = Cluster(n=3, seed=3)
        c.run(80)
        text = c.format_timeline()
        self.assertIn("becomes LEADER", text)
        self.assertTrue(text.startswith("t="))


if __name__ == "__main__":
    unittest.main()
