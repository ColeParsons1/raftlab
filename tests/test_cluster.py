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

    def test_clock_rate_scales_node_ticks(self):
        c = Cluster(n=3, seed=0, election_timeout=(1000, 1000))
        c.set_clock_rate(1, 0.5)
        c.set_clock_rate(2, 3)
        c.run(40)
        self.assertEqual(c.nodes[1]._elapsed, 20)
        self.assertEqual(c.nodes[2]._elapsed, 120)
        self.assertEqual(c.nodes[3]._elapsed, 40)
        self.assertRaises(ValueError, c.set_clock_rate, 1, 0)
        self.assertRaises(ValueError, c.set_clock_rate, 9, 1)

    def test_slow_leader_clock_causes_elections_but_stays_safe(self):
        c = Cluster(n=5, seed=8)
        c.run_until(lambda cl: cl.stable_leader() is not None, 150)
        lead = c.leader()
        c.set_clock_rate(lead, 0.1)   # heartbeats every 50 ticks > timeout
        accepted = []
        for _ in range(100):
            res = c.submit()
            if res:
                accepted.append(res)
            c.run(4)
        # followers time out between its heartbeats and replace it
        self.assertNotEqual(c.stable_leader(), lead)
        self.assertGreaterEqual(len(c.leaders_by_term), 2)
        c.set_clock_rate(lead, 1)
        c.run(150)
        self.assertGreater(sum(c.is_committed(i, t) for _, i, t in accepted), 0)
        self.assertEqual(c.violations, [])

    def test_timeline_for_one_node(self):
        c = Cluster(n=5, seed=6)
        c.run_until(lambda cl: cl.stable_leader() is not None, 150)
        lead = c.leader()
        other = [x for x in c.ids if x != lead][0]
        bystander = [x for x in c.ids if x not in (lead, other)][0]
        c.submit("w")
        c.block(other, bystander)
        c.crash(other)
        c.run(10)
        c.heal()
        lead_rows = [t for _, t in c.timeline_for(lead)]
        self.assertTrue(any("becomes LEADER" in t for t in lead_rows))
        self.assertTrue(any(t.startswith("client -> node %d" % lead)
                            for t in lead_rows))
        self.assertFalse(any("node %d crashes" % other in t for t in lead_rows))
        other_rows = [t for _, t in c.timeline_for(other)]
        self.assertIn("** node %d crashes" % other, other_rows)
        self.assertIn("** link %d -> %d fails (one way)" % (other, bystander),
                      other_rows)
        self.assertIn("** network healed", other_rows)
        self.assertFalse(any("becomes LEADER" in t for t in other_rows))
        self.assertIn("** link %d -> %d fails (one way)" % (other, bystander),
                      [t for _, t in c.timeline_for(bystander)])

    def test_timeline_is_readable(self):
        c = Cluster(n=3, seed=3)
        c.run(80)
        text = c.format_timeline()
        self.assertIn("becomes LEADER", text)
        self.assertTrue(text.startswith("t="))


if __name__ == "__main__":
    unittest.main()
