import io
import unittest
from contextlib import redirect_stdout

from raftlab import cli
from raftlab.cluster import Cluster
from raftlab.node import FOLLOWER, LEADER
from raftlab.scenarios import ELECTION_BOUND, SCENARIOS, churn


def strand_leader(check_quorum):
    c = Cluster(n=5, seed=4, check_quorum=check_quorum)
    c.run_until(lambda cl: cl.stable_leader() is not None, ELECTION_BOUND)
    lead = c.leader()
    others = [x for x in c.ids if x != lead]
    c.partition([lead, others[0]], others[1:])
    c.run(100)
    return c, lead


class TestCheckQuorum(unittest.TestCase):
    def test_stranded_leader_keeps_leading_without_check_quorum(self):
        c, lead = strand_leader(False)
        self.assertEqual(c.nodes[lead].role, LEADER)
        self.assertIsNotNone(c.submit("doomed", node=lead))

    def test_stranded_leader_steps_down_with_check_quorum(self):
        c, lead = strand_leader(True)
        self.assertEqual(c.nodes[lead].role, FOLLOWER)
        self.assertIsNone(c.submit("refused", node=lead))
        self.assertTrue(any("check quorum" in t for _, t in c.timeline))
        c.heal()
        c.run(100)
        self.assertIsNotNone(c.stable_leader())
        self.assertEqual(c.violations, [])

    def test_healthy_leader_never_steps_down(self):
        c = Cluster(n=5, seed=2, check_quorum=True)
        c.run_until(lambda cl: cl.stable_leader() is not None, ELECTION_BOUND)
        lead = c.leader()
        term = c.nodes[lead].current_term
        c.run(500)
        self.assertEqual(c.leader(), lead)
        self.assertEqual(c.nodes[lead].current_term, term)

    def test_single_node_keeps_leading(self):
        c = Cluster(n=1, seed=0, check_quorum=True)
        c.run(200)
        self.assertEqual(c.leader(), 1)

    def test_scenarios_pass_with_both_options(self):
        for name in ("election", "partition", "heal"):
            c, r = SCENARIOS[name](seed=7, pre_vote=True, check_quorum=True)
            self.assertEqual(r["violations"], 0, name)
        c, r = churn(seed=7, ticks=1500, check_quorum=True)
        self.assertEqual(r["violations"], 0)
        self.assertTrue(r["logs_converged"])

    def test_cli_flag(self):
        buf = io.StringIO()
        with redirect_stdout(buf):
            code = cli.main(["--scenario", "partition", "--checkquorum",
                             "--timeline", "-1"])
        self.assertEqual(code, 0)
        self.assertIn("5 nodes, checkquorum,", buf.getvalue())
        self.assertIn("(check quorum)", buf.getvalue())


if __name__ == "__main__":
    unittest.main()
