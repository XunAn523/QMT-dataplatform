from pathlib import Path
import tempfile
import unittest

from historical.hikyuu.ingest.daily_period_snapshot import PERIODS, build_snapshot, persist_snapshot


class DailySnapshotTests(unittest.TestCase):
    def entries(self):
        labels = dict(zip(PERIODS, ('20261108','20261130','20261231','20261231','20261231')))
        return [dict(period=p,status='DATA',row=dict(source_index=labels[p], time='1794096000000.0',
                     open='1691.0000000000002', high='1692', low='1690', close='1691',
                     volume='123.0', amount='1000.5')) for p in PERIODS]

    def snapshot(self, captured='2026-11-03T16:10:00+08:00'):
        return build_snapshot('600519.SH','2026-11-03',captured,self.entries())

    def test_source_values_are_preserved_and_capture_is_not_automatically_asof_verified(self):
        data = self.snapshot()
        self.assertEqual(data['periods'][0]['row']['open'], '1691.0000000000002')
        self.assertEqual(data['periods'][0]['row']['amount'], '1000.5')
        self.assertEqual(data['timing'], 'SAME_LOCAL_DATE_SOURCE_COMPLETENESS_UNVERIFIED')
        self.assertFalse(data['historical_asof_verified'])
        self.assertFalse(data['production_writes'])

    def test_late_capture_cannot_claim_historical_snapshot(self):
        data = self.snapshot('2026-11-04T16:00:00+08:00')
        self.assertEqual(data['timing'], 'CAPTURED_AFTER_ASOF_NOT_A_PROVEN_HISTORICAL_SNAPSHOT')
        self.assertFalse(data['historical_asof_verified'])

    def test_same_day_revisions_are_preserved_separately_and_replay_is_idempotent(self):
        with tempfile.TemporaryDirectory(dir=Path.cwd()) as tmp:
            root = Path(tmp)
            first = self.snapshot()
            revised_entries = self.entries()
            revised_entries[0]['row']['volume'] = '124.0'
            second = build_snapshot('600519.SH','2026-11-03','2026-11-03T16:20:00+08:00',revised_entries)
            a = persist_snapshot(root, first)
            again = persist_snapshot(root, first)
            b = persist_snapshot(root, second)
            self.assertEqual(a, again)
            self.assertNotEqual(a['sha256'], b['sha256'])
            self.assertEqual(len(list(root.glob('*.json'))), 2)

    def test_empty_is_not_success_and_invalid_metadata_rejected(self):
        entries = self.entries()
        entries[0] = dict(period='1w', status='EMPTY_UNRESOLVED')
        data = build_snapshot('600519.SH','2026-11-03','2026-11-03T16:00:00+08:00',entries)
        self.assertEqual(data['periods'][0]['status'], 'EMPTY_UNRESOLVED')
        with self.assertRaises(ValueError):
            build_snapshot('600519.SH','2026-11-03','2026-11-03T16:00:00',entries)
        with self.assertRaises(ValueError):
            build_snapshot('600519.SH','2026-11-03','2026-11-03T16:00:00+08:00',entries[:-1])


if __name__ == '__main__':
    unittest.main()
