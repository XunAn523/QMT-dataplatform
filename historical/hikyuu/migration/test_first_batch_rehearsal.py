import ast
import tempfile
from pathlib import Path
from unittest.mock import Mock
import unittest

from first_batch_rehearsal import BATCH_NAME, PINNED, check_live_target, load_batch
from test_qmt_isolated import WORKER, compare_client


class RehearsalTests(unittest.TestCase):
    def setUp(self):
        self.snapshot = [dict(database='hku_data', name='day_k', engine='MergeTree', create_table_query='original ddl')]
        self.keys = [dict(partition_key='market',sorting_key='market, code, date')]

    def test_pinned_source_tampering_stops_before_database(self):
        with tempfile.TemporaryDirectory() as folder:
            batch = Path(folder) / BATCH_NAME
            batch.mkdir()
            (batch / next(iter(PINNED))).write_text('{}\n')
            with self.assertRaisesRegex(ValueError, 'hash mismatch'): load_batch(folder)

    def test_unchanged_empty_target_passes(self):
        connection = Mock()
        connection.rows.side_effect = [self.snapshot,self.keys,[dict(n='0')]]
        check_live_target(connection,self.snapshot)

    def test_nonempty_day_blocks_even_if_other_security(self):
        connection = Mock()
        connection.rows.side_effect = [self.snapshot,self.keys,[dict(n='1')]]
        with self.assertRaisesRegex(ValueError,'no longer empty'): check_live_target(connection,self.snapshot)

    def test_changed_ddl_stops(self):
        connection = Mock()
        connection.rows.return_value = [dict(self.snapshot[0], create_table_query='changed')]
        with self.assertRaisesRegex(ValueError,'DDL changed'): check_live_target(connection,self.snapshot)

    def test_changed_keys_stop(self):
        connection = Mock()
        connection.rows.side_effect = [self.snapshot,[dict(partition_key='date',sorting_key='code')]]
        with self.assertRaisesRegex(ValueError,'partition/order'): check_live_target(connection,self.snapshot)

    def test_client_worker_compiles_and_accepts_cutoff_timestamp(self):
        ast.parse(WORKER)
        expected = dict(market='SH',code='600000',date=1709740800,
                        open=10000,high=10000,low=10000,close=10000,amount=123000,volume=123000)
        actual = dict(table='day_k',market='SH',code='600000',datetime='2024-03-07 00:00:00',
                      open=10,high=10,low=10,close=10,amount=12.3,volume=123)
        compare_client({'day_k':[expected]},[actual])


if __name__ == '__main__':
    unittest.main()
