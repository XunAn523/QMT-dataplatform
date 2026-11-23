from contextlib import nullcontext
from datetime import datetime, timedelta, timezone
import json
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import Mock

import pandas as pd

from historical.hikyuu.ingest.collect_daily_market_candidate import collect_candidate
from historical.hikyuu.ingest.daily_market_bundle import bundle_files, sha
from historical.hikyuu.ingest.recent_market_process import process
from historical.hikyuu.ingest.recent_market_reconcile import PriorityPause
from historical.hikyuu.ingest.recent_write_guard import guard_short


ZONE = timezone(timedelta(hours=8))


def fixture(folder, download_fail=False):
    api = Mock()
    if download_fail:
        api.download_history_data.side_effect = RuntimeError('source download failed')
    def get(fields, codes, **kwargs):
        period = kwargs['period']
        label = '20261028' if period == '1d' else '20261028150000'
        fmt = '%Y%m%d' if period == '1d' else '%Y%m%d%H%M%S'
        stamp = int(datetime.strptime(label, fmt).replace(tzinfo=ZONE).timestamp() * 1000)
        return {codes[0]: pd.DataFrame([dict(time=stamp, open=12.1, high=12.1, low=12.1,
                                             close=12.1, volume=100, amount=1210)], index=[label])}
    api.get_market_data_ex.side_effect = get
    report, raw = collect_candidate(api, '600900.SH', '2026-10-28',
                                    datetime(2026, 11, 6, 13, tzinfo=ZONE))
    files = bundle_files(report, raw)
    for name, value in files.items():
        (folder / name).write_bytes(value)
    return sha(files['bundle.json'])


class FakeDB:
    def __init__(self):
        self.data = {}
        self.writes = 0

    def rows(self, sql, **kwargs):
        table = sql.split('FROM hku_data.')[1].split()[0]
        return sorted((dict(r) for r in self.data.get(table, [])), key=lambda row: row['date'])

    def request(self, statement, **kwargs):
        table = statement.split('INSERT INTO hku_data.')[1].split()[0]
        self.data.setdefault(table, []).extend(json.loads(line) for line in statement.splitlines()[1:])
        self.writes += 1


PLAN = dict(schema='terminal-recent-continuity-plan-v1', start='2026-10-06', end='2026-11-05',
            securities=[dict(symbol='600900.SH')])
CALENDAR = dict(markets={'SH': dict(days=['2026-10-28'])})


class RecentProcessTests(unittest.TestCase):
    def test_unresolved_daily_attempt_blocks_only_that_period_without_writing_it(self):
        with TemporaryDirectory(dir=Path.cwd()) as tmp:
            root=Path(tmp); source=root/'source'; source.mkdir()
            bundle=fixture(source); daily=root/'daily'; daily.mkdir()
            recent=root; plan='a'*64; control=recent/plan; control.mkdir()
            old=daily/'runs'/'2026-10-28'/'600900_SH'/'min_k'/('b'*64)
            old.mkdir(parents=True)
            (old/'insert-attempt.json').write_text(json.dumps({'status':'INSERT_PENDING_OR_ATTEMPTED'}))
            db=FakeDB()
            result=process(db,source,bundle,PLAN,CALENDAR,control,
                lock_factory=lambda _:nullcontext(),may_start=lambda:True,execute=True,
                write_guard=lambda table,code,day,digest:guard_short(daily,recent,plan,table,code,day,digest))
            self.assertEqual(result['periods'][0]['status'],'RECONCILIATION_REQUIRES_REVIEW')
            self.assertNotIn('min_k',db.data)
            self.assertEqual(db.writes,6,result)

    def test_late_source_reconciles_seven_periods_and_replays_without_writes(self):
        with TemporaryDirectory(dir=Path.cwd()) as root:
            root = Path(root)
            source = root / 'source'
            source.mkdir()
            bundle = fixture(source)
            db = FakeDB()
            args = dict(lock_factory=lambda table: nullcontext(), may_start=lambda: True, execute=True,write_guard=lambda *args:None)
            first = process(db, source, bundle, PLAN, CALENDAR, root / 'work', **args)
            self.assertEqual([p['status'] for p in first['periods'][:7]], ['PERIOD_VERIFIED'] * 7)
            self.assertEqual([p['status'] for p in first['periods'][7:]],
                             ['HISTORICAL_LONG_PERIOD_NOT_EVALUATED'] * 5)
            self.assertEqual(db.data['min_k'][0]['volume'], 100000)
            self.assertEqual(db.writes, 7)
            second = process(db, source, bundle, PLAN, CALENDAR, root / 'work', **args)
            self.assertEqual(db.writes, 7)
            self.assertTrue(all(item['replay'] for item in second['periods'][:7]))
            self.assertFalse(second['historical_asof_verified'])

    def test_failed_base_download_cannot_publish_a_stale_cache(self):
        with TemporaryDirectory(dir=Path.cwd()) as root:
            root = Path(root)
            source = root / 'source'
            source.mkdir()
            bundle = fixture(source, download_fail=True)
            db = FakeDB()
            result = process(db, source, bundle, PLAN, CALENDAR, root / 'work',
                             lock_factory=lambda table: nullcontext(), may_start=lambda: True, execute=True,write_guard=lambda *args:None)
            self.assertEqual(db.writes, 0)
            self.assertTrue(all(item['status'] == 'DOWNLOAD_REQUIRES_REVIEW' for item in result['periods'][:7]))

    def test_daily_priority_pause_resumes_only_unfinished_periods(self):
        with TemporaryDirectory(dir=Path.cwd()) as tmp:
            root = Path(tmp)
            source = root / 'source'
            source.mkdir()
            bundle = fixture(source)
            db = FakeDB()
            decisions = iter([True] * 9 + [False])
            with self.assertRaises(PriorityPause):
                process(db, source, bundle, PLAN, CALENDAR, root / 'work',
                        lock_factory=lambda table:nullcontext(), may_start=lambda:next(decisions), execute=True,write_guard=lambda *args:None)
            self.assertEqual(db.writes, 3)
            result = process(db, source, bundle, PLAN, CALENDAR, root / 'work',
                             lock_factory=lambda table:nullcontext(), may_start=lambda:True, execute=True,write_guard=lambda *args:None)
            self.assertEqual(db.writes, 7)
            self.assertEqual([p['replay'] for p in result['periods'][:7]], [True]*3 + [False]*4)


if __name__ == '__main__':
    unittest.main()
