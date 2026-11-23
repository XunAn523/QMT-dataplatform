from contextlib import nullcontext
from datetime import datetime, timedelta, timezone
import hashlib
import json
from pathlib import Path
import re
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import Mock

import pandas as pd

from historical.hikyuu.ingest.daily_packed_delivery import pack
from historical.hikyuu.ingest.daily_scratch_publication import digest
from historical.hikyuu.ingest.recent_closed_process import process
from historical.hikyuu.ingest.recent_closed_source import bundle_files, capture
from historical.hikyuu.ingest.recent_market_reconcile import PriorityPause
from historical.hikyuu.ingest.test_recent_closed_source import AT, PLAN, evidence


ZONE = timezone(timedelta(hours=8))
PLAN = dict(PLAN, schema='terminal-recent-continuity-plan-v1')


def encoded(day):
    stamp = int(datetime.strptime(day, '%Y-%m-%d').replace(tzinfo=ZONE).timestamp())
    return dict(market='SH', code='600900', date=stamp, open=10000, high=10000,
                low=10000, close=10000, amount=1000, volume=100000)


def source():
    api = Mock()
    days = {'1w':[('20261011', 2), ('20261018', 5), ('20261025', 5), ('20261101', 5)],
            '1mon':[('20261031', 17)]}
    def get(fields, codes, **kwargs):
        samples = days[kwargs['period']]
        rows = [dict(time=int(datetime.strptime(d, '%Y%m%d').replace(tzinfo=ZONE).timestamp()*1000),
                     open=10, high=10, low=10, close=10, volume=100*n, amount=1000*n) for d,n in samples]
        return {codes[0]:pd.DataFrame(rows, index=[d for d,_ in samples])}
    api.get_market_data_ex.side_effect = get
    return api


class FakeDB:
    def __init__(self): self.data, self.writes = {}, 0
    def rows(self, sql, **kwargs):
        table = sql.split('FROM hku_data.')[1].split()[0]
        low = int(re.search(r'date>=toDateTime\((\d+)\)', sql).group(1))
        match = re.search(r'date(<=|<)toDateTime\((\d+)\)', sql)
        upper, inclusive = int(match.group(2)), match.group(1) == '<='
        return sorted((dict(r) for r in self.data.get(table, []) if low <= r['date']
                       and (r['date'] <= upper if inclusive else r['date'] < upper)), key=lambda r:r['date'])
    def request(self, statement, **kwargs):
        table = statement.split('INSERT INTO hku_data.')[1].split()[0]
        self.data.setdefault(table, []).extend(json.loads(line) for line in statement.splitlines()[1:])
        self.writes += 1


def setup(root, missing=None):
    calendar = evidence()
    for day in calendar['markets']['SH']['days']:
        if day > '2026-10-30' or day == missing: continue
        row = encoded(day)
        path = root / 'control' / 'source-index' / day / '600900_SH.json'
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(json.dumps(dict(schema='recent-daily-source-index-v1', code='600900.SH',
                                        trade_day=day, status='DAILY_SOURCE_CAPTURED', encoded_day=row,
                                        encoded_day_sha256=digest(row))), encoding='utf-8')
    report, raw = capture(source(), '600900.SH', PLAN, calendar, AT)
    files = bundle_files(report, raw)
    bundle_sha = hashlib.sha256(files['bundle.json']).hexdigest()
    archive = root / ('packed_' + bundle_sha + '.zip')
    archive.write_bytes(pack(files))
    return calendar, archive, bundle_sha


class RecentClosedProcessTests(unittest.TestCase):
    def test_pending_daily_week_write_blocks_closed_week_recovery(self):
        from historical.hikyuu.ingest.recent_write_guard import guard_closed
        with TemporaryDirectory(dir=Path.cwd()) as tmp:
            root=Path(tmp); calendar,archive,sha=setup(root)
            daily=root/'daily'; daily.mkdir(); recent=root/'recent'; recent.mkdir()
            plan='a'*64; (recent/plan).mkdir()
            old=daily/'runs'/'2026-10-28'/'600900_SH'/'week_k'/('b'*64)
            old.mkdir(parents=True)
            (old/'revision-attempt.json').write_text(json.dumps({'status':'MUTATION_PENDING_OR_ATTEMPTED'}))
            db=FakeDB()
            result=process(db,archive,sha,PLAN,calendar,root/'control',
                lock_factory=lambda _:nullcontext(),may_start=lambda:True,execute=True,
                write_guard=lambda table,code,day,digest:guard_closed(daily,recent,plan,table,code,day,digest))
            self.assertEqual(sum(p['status']=='CLOSED_PERIOD_REQUIRES_REVIEW' for p in result['periods']),1,result)
            self.assertEqual(db.writes,4)

    def test_finished_periods_reconcile_and_replay_without_duplicate_writes(self):
        with TemporaryDirectory(dir=Path.cwd()) as tmp:
            root = Path(tmp)
            calendar, archive, sha = setup(root)
            db = FakeDB()
            kwargs = dict(lock_factory=lambda table:nullcontext(), may_start=lambda:True, execute=True,write_guard=lambda *args:None)
            first = process(db, archive, sha, PLAN, calendar, root / 'control', **kwargs)
            self.assertEqual([p['status'] for p in first['periods']], ['PERIOD_VERIFIED']*5)
            self.assertEqual(db.writes, 5)
            self.assertTrue(first['production_writes'])
            second = process(db, archive, sha, PLAN, calendar, root / 'control', **kwargs)
            self.assertTrue(all(p['status'] == 'EXISTING_PERIOD_PRESERVED_UNVERIFIED' for p in second['periods']))
            self.assertEqual(db.writes, 5)

    def test_missing_one_daily_source_holds_its_week_and_month_for_review(self):
        with TemporaryDirectory(dir=Path.cwd()) as tmp:
            root = Path(tmp)
            calendar, archive, sha = setup(root, missing='2026-10-28')
            db = FakeDB()
            result = process(db, archive, sha, PLAN, calendar, root / 'control',
                             lock_factory=lambda table:nullcontext(), may_start=lambda:True, execute=True,write_guard=lambda *args:None)
            counts = [p['status'] for p in result['periods']]
            self.assertEqual(counts.count('DAILY_SOURCE_REQUIRES_REVIEW'), 2)
            self.assertEqual(db.writes, 3)

    def test_priority_pause_replays_a_previously_inserted_closed_period_safely(self):
        with TemporaryDirectory(dir=Path.cwd()) as tmp:
            root = Path(tmp)
            calendar, archive, sha = setup(root)
            db = FakeDB()
            decisions = iter([True] * 3 + [False])
            with self.assertRaises(PriorityPause):
                process(db, archive, sha, PLAN, calendar, root / 'control',
                        lock_factory=lambda _:nullcontext(), may_start=lambda:next(decisions), execute=True,write_guard=lambda *args:None)
            self.assertEqual(db.writes, 1)
            process(db, archive, sha, PLAN, calendar, root / 'control',
                    lock_factory=lambda _:nullcontext(), may_start=lambda:True, execute=True,write_guard=lambda *args:None)
            self.assertEqual(db.writes, 5)


if __name__ == '__main__':
    unittest.main()
