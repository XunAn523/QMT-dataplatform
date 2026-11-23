import unittest
from unittest.mock import patch

from historical.hikyuu.ingest.run_market_minute_pilot import preflight


class PilotPreflightTests(unittest.TestCase):
    def setUp(self):
        self.samples = [('600519.SH', 'a' * 64, 1, True), ('920028.BJ', 'b' * 64, 0, False)]
        self.inventory = dict(status='HOLDINGS_MINUTE_INVENTORY_NO_WRITES', production_writes=False,
                              symbols=[dict(symbol=s[0]) for s in self.samples])
        self.row = dict(market='SH', code='600519', date=1, open=1, high=1, low=1, close=1, amount=1, volume=1)

    def load(self, folder, digest):
        control = digest.startswith('a')
        bundle = dict(code='600519.SH' if control else '920028.BJ', start='20240301', end='20240306')
        return bundle, {}, [self.row] if control else []

    @patch('historical.hikyuu.ingest.run_market_minute_pilot.target_snapshot')
    @patch('historical.hikyuu.ingest.run_market_minute_pilot.load_chunk')
    def test_control_replay_and_empty_source_are_separate(self, load, snapshot):
        load.side_effect = self.load
        snapshot.return_value = dict(rows=[self.row])
        result = preflight(self.samples, self.inventory, object())
        self.assertEqual(result[0]['identical'], 1)
        self.assertEqual(result[1]['status'], 'EMPTY_SOURCE_NOT_ACCEPTED')

    @patch('historical.hikyuu.ingest.run_market_minute_pilot.target_snapshot')
    @patch('historical.hikyuu.ingest.run_market_minute_pilot.load_chunk')
    def test_stops_for_control_gap_or_conflicting_values(self, load, snapshot):
        load.side_effect = self.load
        snapshot.return_value = dict(rows=[])
        with self.assertRaises(ValueError):
            preflight(self.samples, self.inventory, object())
        snapshot.return_value = dict(rows=[dict(self.row, close=2)])
        with self.assertRaises(ValueError):
            preflight(self.samples, self.inventory, object())

    def test_different_scope_is_rejected(self):
        self.inventory['symbols'].pop()
        with self.assertRaises(ValueError):
            preflight(self.samples, self.inventory, object())


if __name__ == '__main__':
    unittest.main()
