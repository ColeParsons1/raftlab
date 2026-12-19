import unittest

from raftlab.cluster import Cluster
from raftlab.scenarios import ELECTION_BOUND


def ready(seed, **kw):
    c = Cluster(n=5, seed=seed, **kw)
    c.run_until(lambda cl: cl.stable_leader() is not None, ELECTION_BOUND)
    return c, c.leader()


class TestLeadershipTransfer(unittest.TestCase):
    def test_transfer_to_up_to_date_follower(self):
        for seed in range(4):
            for pre_vote in (False, True):
                c, lead = ready(seed, pre_vote=pre_vote)
                _, idx, term = c.submit("before")
                c.run(20)
                target = [x for x in c.ids if x != lead][-1]
                self.assertTrue(c.transfer(target))
                used = c.run_until(lambda cl: cl.stable_leader() == target, 60)
                self.assertIsNotNone(used, (seed, pre_vote))
                self.assertLess(used, 15)  # no election timeout needed
                self.assertTrue(c.is_committed(idx, term))
                res = c.submit("after")
                self.assertEqual(res[0], target)
                c.run(20)
                self.assertTrue(c.is_committed(res[1], res[2]))
                self.assertEqual(c.violations, [])

    def test_transfer_catches_up_a_lagging_target(self):
        c, lead = ready(2)
        target = [x for x in c.ids if x != lead][0]
        c.isolate(target)
        writes = []
        for i in range(10):
            writes.append(c.submit("w%d" % i))
            c.run(2)
        c.heal()
        self.assertTrue(c.transfer(target))
        self.assertIsNone(c.submit("refused during transfer"))
        c.run_until(lambda cl: cl.stable_leader() == target, 100)
        self.assertEqual(c.stable_leader(), target)
        c.run(20)
        for _, idx, term in writes:
            self.assertTrue(c.is_committed(idx, term))
        self.assertEqual(c.nodes[target].applied[:10],
                         ["w%d" % i for i in range(10)])
        self.assertEqual(c.violations, [])

    def test_unreachable_target_is_abandoned(self):
        c, lead = ready(3)
        target = [x for x in c.ids if x != lead][0]
        c.crash(target)
        self.assertFalse(c.transfer(target))
        c.restart(target)
        c.isolate(target)
        self.assertTrue(c.transfer(target))
        c.run(40)
        self.assertEqual(c.leader(), lead)
        self.assertIsNotNone(c.submit("accepted again"))
        self.assertIn("abandons leadership transfer", c.format_timeline())

    def test_transfer_scenario(self):
        from raftlab.scenarios import transfer
        for seed in (1, 7, 13):
            c, r = transfer(seed=seed)
            self.assertTrue(r["transfer_started"])
            self.assertEqual(r["new_leader"], r["target"])
            self.assertEqual(r["writes_committed"], r["writes_accepted"])
            self.assertEqual(r["writes_accepted"], 10)
            self.assertEqual(r["violations"], 0)

    def test_refusals(self):
        c, lead = ready(1)
        self.assertFalse(c.transfer(lead))
        follower = [x for x in c.ids if x != lead][0]
        self.assertIsNone(c.nodes[follower].transfer_leadership(lead))


if __name__ == "__main__":
    unittest.main()
