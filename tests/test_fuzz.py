import io
import random
import unittest
from contextlib import redirect_stdout

from raftlab import fuzz
from raftlab.fuzz import CarelessVoter


FAST = dict(ticks=300, settle=100)


class TestFuzz(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.failures = fuzz.fuzz(runs=6, seed=1, node_class=CarelessVoter,
                                 **FAST)
    def test_generate_is_deterministic_and_sorted(self):
        a = fuzz.generate(random.Random(3), n=5, ticks=400, events=25)
        b = fuzz.generate(random.Random(3), n=5, ticks=400, events=25)
        self.assertEqual(a, b)
        self.assertEqual(len(a), 25)
        self.assertEqual([e[0] for e in a], sorted(e[0] for e in a))
        self.assertTrue(all(e[1] in fuzz.KINDS for e in a))

    def test_correct_node_survives_fuzzing(self):
        self.assertEqual(fuzz.fuzz(runs=6, seed=2, **FAST), [])

    def test_planted_vote_bug_is_found(self):
        self.assertGreater(len(self.failures), 0)
        run_seed, schedule, violations = self.failures[0]
        self.assertTrue(schedule)
        self.assertTrue(violations)
        # the failure replays exactly from its schedule and seed
        again = fuzz.run_schedule(schedule, seed=run_seed,
                                  node_class=CarelessVoter, **FAST)
        self.assertEqual(again.violations, violations)

    def test_shrink_finds_one_minimal_subset(self):
        # synthetic predicate: fails whenever events 3 and 7 are both present
        schedule = [(i, "heal") for i in range(10)]

        def fails(s):
            ticks = {e[0] for e in s}
            return 3 in ticks and 7 in ticks
        self.assertEqual(fuzz.shrink(schedule, fails), [(3, "heal"), (7, "heal")])

    def test_shrinks_planted_bug_to_a_minimal_reproducer(self):
        run_seed, schedule, _ = self.failures[0]

        def fails(s):
            return bool(fuzz.run_schedule(s, seed=run_seed,
                                          node_class=CarelessVoter,
                                          stop_on_violation=True,
                                          **FAST).violations)
        small = fuzz.shrink(schedule, fails)
        self.assertTrue(fails(small))
        self.assertLess(len(small), len(schedule))
        for i in range(len(small)):
            self.assertFalse(fails(small[:i] + small[i + 1:]))

    def test_nonsense_events_are_skipped(self):
        schedule = [(5, "restart", 1), (10, "crash", 2), (11, "crash", 2),
                    (20, "heal"), (30, "restart", 2)]
        c = fuzz.run_schedule(schedule, ticks=60, settle=60)
        self.assertEqual(c.violations, [])
        self.assertEqual(sorted(c.live()), c.ids)

    def test_cli(self):
        buf = io.StringIO()
        with redirect_stdout(buf):
            code = fuzz.main(["--runs", "3", "--seed", "4", "--ticks", "300"])
        self.assertEqual(code, 0)
        self.assertIn("fuzzed 3 schedules", buf.getvalue())
        self.assertIn("0 failing", buf.getvalue())

    def test_cli_planted_bug_with_shrink(self):
        buf = io.StringIO()
        with redirect_stdout(buf):
            code = fuzz.main(["--runs", "2", "--seed", "2", "--ticks", "300",
                              "--bug", "careless-vote", "--shrink"])
        self.assertEqual(code, 1)
        self.assertIn("shrunk run seed", buf.getvalue())
        self.assertIn("lacks committed index", buf.getvalue())


if __name__ == "__main__":
    unittest.main()
