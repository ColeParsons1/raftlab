import io
import json
import unittest
from contextlib import redirect_stderr, redirect_stdout

from raftlab import cli
from raftlab.scenarios import (ELECTION_BOUND, SCENARIOS, churn, election, heal,
                               oneway, partition)

SEEDS = (1, 7, 13, 42)


class TestScenarios(unittest.TestCase):
    def test_election_bounded(self):
        for seed in SEEDS:
            c, r = election(seed=seed)
            self.assertTrue(r["leader_within_bound"], (seed, r))
            self.assertLessEqual(r["ticks_to_first_leader"], ELECTION_BOUND)
            self.assertNotEqual(r["first_leader"], r["second_leader"])
            self.assertEqual(r["violations"], 0)

    def test_majority_writes_survive_minority_partition(self):
        for seed in SEEDS:
            c, r = partition(seed=seed)
            self.assertIn(r["old_leader"], r["minority"])
            self.assertNotIn(r["new_leader"], r["minority"])
            self.assertGreater(r["writes_committed_by_majority"], 0)
            self.assertTrue(r["majority_writes_survive_heal"], (seed, r))
            self.assertEqual(r["stranded_writes_committed"], 0)
            self.assertTrue(r["logs_converged"])
            self.assertEqual(r["violations"], 0)

    def test_partition_minority_is_a_minority_for_any_size(self):
        for n in (3, 4, 5, 6, 7):
            c, r = partition(seed=7, n=n)
            self.assertEqual(len(r["minority"]), (n - 1) // 2, n)
            self.assertIsNotNone(r["new_leader"], (n, r))
            self.assertTrue(r["majority_writes_survive_heal"], (n, r))
            self.assertEqual(r["stranded_writes_committed"], 0)
            self.assertEqual(r["violations"], 0)

    def test_lagging_node_catches_up_after_heal(self):
        for seed in SEEDS:
            c, r = heal(seed=seed)
            self.assertLess(r["lagger_commit_before_heal"],
                            r["cluster_commit_before_heal"])
            self.assertTrue(r["caught_up"], (seed, r))
            self.assertTrue(r["identical_log"])
            self.assertEqual(r["violations"], 0)

    def test_churn_never_overwrites_committed_entries(self):
        for seed in SEEDS:
            c, r = churn(seed=seed, ticks=2000)
            self.assertEqual(r["violations"], 0, c.violations[:3])
            self.assertTrue(r["logs_converged"])
            self.assertGreater(r["final_commit_index"], 50)

    def test_at_most_one_leader_per_term(self):
        for seed in SEEDS:
            c, _ = churn(seed=seed, ticks=1500)
            seen = {}
            # replay the timeline: every "becomes LEADER for term T" line
            for _, text in c.timeline:
                if "becomes LEADER for term" in text:
                    nid = int(text.split()[1])
                    term = int(text.split("term")[1].split()[0])
                    self.assertEqual(seen.setdefault(term, nid), nid)
            self.assertGreater(len(seen), 1)

    def test_determinism(self):
        for name, fn in SCENARIOS.items():
            a, ra = fn(seed=5)
            b, rb = fn(seed=5)
            self.assertEqual(a.timeline, b.timeline, name)
            self.assertEqual(ra, rb)

    def test_cli_runs(self):
        buf = io.StringIO()
        with redirect_stdout(buf):
            code = cli.main(["--scenario", "heal", "--seed", "7", "--timeline", "5"])
        self.assertEqual(code, 0)
        self.assertIn("safety invariants: OK", buf.getvalue())

    def test_deaf_node_disrupts_only_without_pre_vote(self):
        for seed in (1, 7, 13):
            _, plain = oneway(seed=seed)
            _, pv = oneway(seed=seed, pre_vote=True)
            self.assertGreater(plain["elections_during_fault"], 0, seed)
            self.assertGreater(plain["terms_added_during_fault"], 3)
            self.assertEqual(pv["elections_during_fault"], 0, seed)
            self.assertEqual(pv["terms_added_during_fault"], 0)
            self.assertGreaterEqual(pv["writes_committed"],
                                    plain["writes_committed"])
            for r in (plain, pv):
                self.assertTrue(r["logs_converged"])
                self.assertEqual(r["violations"], 0)

    def test_scenarios_pass_with_pre_vote(self):
        for seed in (1, 7):
            for name in ("election", "partition", "heal"):
                c, r = SCENARIOS[name](seed=seed, pre_vote=True)
                self.assertTrue(c.pre_vote)
                self.assertEqual(r["violations"], 0, (name, seed))
            c, r = churn(seed=seed, ticks=1500, pre_vote=True)
            self.assertEqual(r["violations"], 0)
            self.assertTrue(r["logs_converged"])
            # with PreVote, cut-off nodes stop inflating terms
            self.assertLess(max(n.current_term for n in c.nodes.values()), 15)

    def test_cli_prevote_flag(self):
        buf = io.StringIO()
        with redirect_stdout(buf):
            code = cli.main(["--scenario", "election", "--prevote",
                             "--timeline", "0"])
        self.assertEqual(code, 0)
        self.assertIn("5 nodes, prevote,", buf.getvalue())

    def test_cli_ticks_sets_scenario_length(self):
        buf = io.StringIO()
        with redirect_stdout(buf):
            code = cli.main(["--scenario", "churn", "--ticks", "400",
                             "--timeline", "0"])
        self.assertEqual(code, 0)
        self.assertIn("  ticks                          400\n", buf.getvalue())

    def test_scenarios_survive_message_loss(self):
        for seed in (1, 13):
            for name in ("election", "partition", "heal", "oneway", "transfer"):
                c, r = SCENARIOS[name](seed=seed, drop_rate=0.05)
                self.assertEqual(c.network.drop_rate, 0.05)
                self.assertGreater(c.network.stats["dropped"], 0)
                self.assertEqual(r["violations"], 0, (name, seed))
            c, _ = churn(seed=seed, ticks=300, drop_rate=0.0)
            self.assertEqual(c.network.drop_rate, 0.0)
            c, _ = churn(seed=seed, ticks=300)
            self.assertEqual(c.network.drop_rate, 0.02)

    def test_cli_drop_rate(self):
        buf = io.StringIO()
        with redirect_stdout(buf):
            code = cli.main(["--scenario", "heal", "--drop-rate", "0.05",
                             "--json"])
        self.assertEqual(code, 0)
        self.assertTrue(json.loads(buf.getvalue())["report"]["caught_up"])

    def test_cli_node_filter(self):
        buf = io.StringIO()
        with redirect_stdout(buf):
            code = cli.main(["--scenario", "partition", "--node", "1",
                             "--timeline", "-1"])
        self.assertEqual(code, 0)
        out = buf.getvalue()
        self.assertIn("events about node 1) --", out)
        self.assertIn("node 1 drops 3 conflicting entries", out)
        self.assertNotIn("node 3 becomes LEADER", out)

    def test_cli_json_output(self):
        buf = io.StringIO()
        with redirect_stdout(buf):
            code = cli.main(["--scenario", "election", "--seed", "7",
                             "--json", "--timeline", "3"])
        self.assertEqual(code, 0)
        data = json.loads(buf.getvalue())
        self.assertTrue(data["safe"])
        self.assertEqual(data["scenario"], "election")
        self.assertEqual(len(data["final_state"]), 5)
        self.assertEqual(len(data["timeline"]), 3)
        self.assertEqual(data["report"]["violations"], 0)
        self.assertIn("down", [n["role"] for n in data["final_state"]])
        _, report = election(seed=7)
        self.assertEqual(data["report"], json.loads(json.dumps(report)))

    def test_cli_rejects_bad_arguments(self):
        for argv in (["--nodes", "2"], ["--nodes", "0"], ["--nodes", "99"],
                     ["--timeline", "-5"], ["--ticks", "50"],
                     ["--scenario", "churn", "--ticks", "0"],
                     ["--drop-rate", "1.0"], ["--drop-rate", "-0.1"],
                     ["--node", "6"], ["--node", "0"]):
            err = io.StringIO()
            with redirect_stderr(err), self.assertRaises(SystemExit) as cm:
                cli.main(argv)
            self.assertEqual(cm.exception.code, 2, argv)
            self.assertRegex(err.getvalue(), "must be|only applies")


if __name__ == "__main__":
    unittest.main()
