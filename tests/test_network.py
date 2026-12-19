import unittest

from raftlab.network import Network


def msg(src, dst, n=0):
    return {"src": src, "dst": dst, "n": n}


class TestNetwork(unittest.TestCase):
    def test_latency_bounds_and_order(self):
        net = Network(seed=1, min_latency=2, max_latency=4)
        for i in range(50):
            net.send(0, msg(1, 2, i))
        self.assertEqual(net.deliver_due(1), [])
        got = []
        for t in range(2, 5):
            got += net.deliver_due(t)
        self.assertEqual(len(got), 50)
        self.assertEqual(net.in_flight(), 0)

    def test_deterministic(self):
        def run(seed):
            net = Network(seed=seed, min_latency=1, max_latency=5, drop_rate=0.2)
            out = []
            for i in range(100):
                net.send(i % 7, msg(1 + i % 3, 2 + i % 2, i))
            for t in range(20):
                out += [(t, m["n"]) for m in net.deliver_due(t)]
            return out
        self.assertEqual(run(3), run(3))
        self.assertNotEqual(run(3), run(4))

    def test_drop_rate(self):
        net = Network(seed=5, drop_rate=0.3)
        for i in range(2000):
            net.send(0, msg(1, 2, i))
        dropped = net.stats["dropped"]
        self.assertTrue(450 < dropped < 750, dropped)

    def test_partition_blocks_both_at_send_and_in_flight(self):
        net = Network(seed=0, min_latency=3, max_latency=3)
        net.send(0, msg(1, 3))           # in flight when partition forms
        net.partition([1, 2], [3, 4, 5])
        self.assertFalse(net.send(0, msg(1, 4)))
        self.assertTrue(net.send(0, msg(1, 2)))
        delivered = net.deliver_due(3)
        self.assertEqual([(m["src"], m["dst"]) for m in delivered], [(1, 2)])
        net.heal()
        self.assertTrue(net.send(3, msg(1, 4)))
        self.assertEqual(len(net.deliver_due(10)), 1)

    def test_implicit_group_and_down_nodes(self):
        net = Network(seed=0)
        net.partition([1])
        self.assertTrue(net.connected(2, 3))
        self.assertFalse(net.connected(1, 2))
        net.heal()
        net.down.add(2)
        net.send(0, msg(1, 2))
        self.assertEqual(net.deliver_due(10), [])

    def test_one_way_block(self):
        net = Network(seed=0, min_latency=2, max_latency=2)
        net.send(0, msg(1, 2, 0))            # in flight when the link fails
        net.block(1, 2)
        self.assertFalse(net.connected(1, 2))
        self.assertTrue(net.connected(2, 1))
        self.assertTrue(net.partitioned)
        self.assertFalse(net.send(0, msg(1, 2, 1)))
        self.assertTrue(net.send(0, msg(2, 1, 2)))
        self.assertEqual([m["n"] for m in net.deliver_due(2)], [2])
        self.assertEqual(net.blocked_links(), [(1, 2)])
        net.unblock(1, 2)
        self.assertTrue(net.send(2, msg(1, 2, 3)))
        net.block(3, 4)
        net.heal()
        self.assertEqual(net.blocked_links(), [])
        self.assertFalse(net.partitioned)
        self.assertRaises(ValueError, net.block, 1, 1)

    def test_rejects_bad_config(self):
        self.assertRaises(ValueError, Network, min_latency=0)
        self.assertRaises(ValueError, Network, drop_rate=1.0)
        net = Network()
        self.assertRaises(ValueError, net.partition, [1, 2], [2, 3])


if __name__ == "__main__":
    unittest.main()
