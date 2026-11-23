"""Contract tests for the reviewed Hikyuu incremental-maintenance scope."""
import json
from pathlib import Path
import unittest

from audit_hikyuu_database_inventory import FORMAL


SCOPE = Path(__file__).with_name('incremental_scope_20261016.json')


class IncrementalScopeTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.scope = json.loads(SCOPE.read_text(encoding='utf-8'))

    def test_every_official_table_has_one_explicit_policy(self):
        formal = {
            database + '.' + table
            for database, tables in FORMAL.items() for table in tables
        }
        self.assertEqual(set(self.scope['formal_tables']), formal)

    def test_all_native_intraday_periods_are_daily_publish_targets(self):
        required = {
            table for table, policy in self.scope['formal_tables'].items()
            if policy['class'] == 'REQUIRED_DAILY_PUBLISH'
        }
        self.assertEqual(required, {
            'hku_data.day_k', 'hku_data.min_k', 'hku_data.min5_k',
            'hku_data.min15_k', 'hku_data.min30_k', 'hku_data.min60_k'})

    def test_external_and_deferred_tables_cannot_be_written(self):
        allowed = {
            'READ_ONLY_FOR_THIS_TASK',
            ('READ_ONLY_FOR_THIS_TASK; '
             'DAILY_SCHEDULER_USES_TDX_SENTINEL_SESSIONS'),
            'NO_WRITE',
            'NO_WRITE_UNTIL_BACKFILL_IS_EXACTLY_VERIFIED',
            'NO_WRITE_UNTIL_DIRECT_TDX_BACKFILL_IS_EXACTLY_VERIFIED',
        }
        for table, policy in self.scope['formal_tables'].items():
            if policy['class'].startswith(('EXTERNAL_', 'DEFERRED_')):
                self.assertIn(policy['write_policy'], allowed, table)

    def test_incremental_boundary_is_not_a_guessed_calendar_day(self):
        boundary = self.scope['daily_boundary']
        self.assertEqual(boundary['catch_up_start_exclusive'], '2026-10-09')
        self.assertEqual(
            boundary['catch_up_end'], 'LATEST_COMPLETED_ACCEPTED_TRADING_SESSION')
        self.assertTrue(boundary['do_not_infer_holidays_from_empty_source'])

    def test_closed_long_periods_use_native_tdx_without_local_aggregation(self):
        direct = [policy for policy in self.scope['formal_tables'].values()
                  if policy['class'] == 'REQUIRED_NATIVE_TDX_PUBLISH']
        self.assertEqual(len(direct), 4)
        self.assertTrue(all(
            policy['cadence'].startswith('AFTER_EACH_CLOSED_')
            and policy['write_policy']
            == 'PUBLISH_ONLY_TDX_NATIVE_CLOSED_PERIOD_ROWS_IDEMPOTENTLY'
            for policy in direct))

    def test_periods_without_direct_source_stay_empty(self):
        unavailable = {
            table for table, policy in self.scope['formal_tables'].items()
            if policy['class'] == 'UNAVAILABLE_NO_APPROVED_DIRECT_SOURCE'
        }
        self.assertEqual(unavailable, {
            'hku_data.halfyear_k', 'hku_data.hour2_k'})

    def test_factor_storage_is_never_claimed_as_formal_incremental_scope(self):
        self.assertFalse(any(
            table.startswith('hku_data.factor_')
            for table in self.scope['formal_tables']))
        self.assertTrue(any(
            'factor_' in item
            for item in self.scope['remaining_work']['not_owned_by_this_task']))


if __name__ == '__main__':
    unittest.main()
