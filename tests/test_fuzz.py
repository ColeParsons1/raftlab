import io
import random
import unittest
from contextlib import redirect_stdout

from raftlab import fuzz
from raftlab.node import RaftNode


class CarelessVoter(RaftNode):
    """Planted bug: grants votes without the up-to-date-log check."""

    def _on_request_vote(self, msg):
        granted = (msg["term"] == self.current_term
                   and self.voted_for in (None, msg["src"]))
        if granted:
            self.voted_for = msg["src"]
            self._reset_election_timer()
        return [self._msg(msg["src"], "vote_reply", granted=granted)]


class TestFuzz(unittest.TestCase):
    def test_generate_is_deterministic_and_sorted(self):
        a = fuzz.generate(random.Random(3), n=5, ticks=400, events=25)
        b = fuzz.generate(random.Random(3), n=5, ticks=400, events=25)
        self.assertEqual(a, b)
        self.assertEqual(len(a), 25)
        self.assertEqual([e[0] for e in a], sorted(e[0] for e in a))
        self.assertTrue(all(e[1] in fuzz.KINDS for e in a))

    def test_correct_node_survives_fuzzing(self):
        self.assertEqual(fuzz.fuzz(runs=6, seed=2), [])

    def test_planted_vote_bug_is_found(self):
        failures = fuzz.fuzz(runs=10, seed=1, node_class=CarelessVoter)
        self.assertGreater(len(failures), 0)
        run_seed, schedule, violations = failures[0]
        self.assertTrue(schedule)
        self.assertTrue(violations)
        # the failure replays exactly from its schedule and seed
        again = fuzz.run_schedule(schedule, seed=run_seed,
                                  node_class=CarelessVoter)
        self.assertEqual(again.violations, violations)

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


if __name__ == "__main__":
    unittest.main()
