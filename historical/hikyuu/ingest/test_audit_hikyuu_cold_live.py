import datetime as dt
import unittest
from unittest.mock import patch

from historical.hikyuu.ingest.audit_hikyuu_cold_live import PERIODS, check_pair, client_cases


class ColdLiveAuditTests(unittest.TestCase):
    def test_live_and_backup_identity_and_disk_are_checked(self):
        live = dict(uuid='cold', data_paths=['/cold/clickhouse/store/store/cold/'])
        backup = dict(uuid='hot', data_paths=['/var/lib/clickhouse/store/hot/'])
        check_pair('hot', 'cold', live, backup, [dict(disk_name='cold_hdd')], [dict(disk_name='default')])
        with self.assertRaises(ValueError):
            check_pair('hot', 'cold', live, backup, [dict(disk_name='default')], [])
        with self.assertRaises(ValueError):
            check_pair('hot', 'wrong', live, backup, [], [])

    @patch('historical.hikyuu.ingest.audit_hikyuu_cold_live.ZoneInfo',
           return_value=dt.timezone(dt.timedelta(hours=8)))
    def test_each_populated_period_gets_a_bounded_native_case(self, _):
        class FakeDB:
            def rows(self, sql):
                if "market='SH'" not in sql or "code='600519'" not in sql:
                    return []
                return [dict(market='SH', code='600519', date=1793030400,
                             open='1', high='1', low='1', close='1', amount='2', volume='3')]
        cases, expected = client_cases(FakeDB())
        self.assertEqual(set(expected), set(PERIODS))
        self.assertEqual(len(cases), len(PERIODS))
        self.assertTrue(all(len(rows) == 1 for rows in expected.values()))
        self.assertTrue(all(case['start'] < case['end'] for case in cases))


if __name__ == '__main__':
    unittest.main()
