"""Larger clusters: every scenario on 7 and 9 nodes at several seeds."""

import unittest

from raftlab.scenarios import SCENARIOS, churn

SEEDS = (3, 11, 29)


class TestScale(unittest.TestCase):
    def test_all_scenarios_on_7_and_9_nodes(self):
        for n in (7, 9):
            for seed in SEEDS:
                for name in ("election", "partition", "heal", "oneway"):
                    c, r = SCENARIOS[name](seed=seed, n=n)
                    self.assertEqual(r["violations"], 0, (name, n, seed))
                    self.assertEqual(len(c.ids), n)
                    if "logs_converged" in r:
                        self.assertTrue(r["logs_converged"], (name, n, seed))
                    if "caught_up" in r:
                        self.assertTrue(r["caught_up"], (name, n, seed))
                    if "majority_writes_survive_heal" in r:
                        self.assertTrue(r["majority_writes_survive_heal"],
                                        (name, n, seed))

    def test_long_churn_on_9_nodes(self):
        c, r = churn(seed=5, n=9, ticks=6000)
        self.assertEqual(r["violations"], 0)
        self.assertTrue(r["logs_converged"])
        self.assertGreater(r["crashes"], 10)
        self.assertGreater(r["final_commit_index"], 400)


if __name__ == "__main__":
    unittest.main()
