"""Exercise source/target reconciliation and closed periods with isolated fixtures."""
from contextlib import nullcontext
from datetime import datetime, timedelta, timezone
import hashlib
import json
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import Mock

import pandas as pd

from historical.hikyuu.ingest.collect_daily_market_candidate import collect_candidate
from historical.hikyuu.ingest.daily_market_bundle import bundle_files, sha
from historical.hikyuu.ingest.daily_packed_delivery import pack
from historical.hikyuu.ingest.daily_packed_delivery import deliver_packed, materialize
from historical.hikyuu.ingest.daily_market_capture_queue import capture_and_deliver, deliver_staged
from historical.hikyuu.ingest.daily_transport_retry import retry_transport
from historical.hikyuu.ingest.recent_closed_process import process as process_closed
from historical.hikyuu.ingest.recent_closed_source import bundle_files as closed_files, capture as capture_closed
from historical.hikyuu.ingest.recent_market_process import process
from historical.hikyuu.ingest.recent_market_source_index import inspect
from historical.hikyuu.ingest.test_recent_closed_process import FakeDB, source as closed_source
from historical.hikyuu.ingest.test_recent_closed_source import AT, evidence
from historical.hikyuu.ingest.test_daily_packed_delivery import LocalSFTP


ZONE = timezone(timedelta(hours=8))
CODE = '600900.SH'
PLAN = dict(schema='terminal-recent-continuity-plan-v1', start='2026-10-06', end='2026-10-30',
            securities=[dict(symbol=CODE)])


def daily_source(day):
    api = Mock()
    compact = day.replace('-', '')
    def get(fields, codes, **kwargs):
        period = kwargs['period']
        label = compact if period == '1d' else compact + '150000'
        fmt = '%Y%m%d' if period == '1d' else '%Y%m%d%H%M%S'
        stamp = int(datetime.strptime(label, fmt).replace(tzinfo=ZONE).timestamp() * 1000)
        return {codes[0]:pd.DataFrame([dict(time=stamp, open=10, high=10, low=10, close=10,
                                            volume=100, amount=1000)], index=[label])}
    api.get_market_data_ex.side_effect = get
    return api


class RecentEndToEndTests(unittest.TestCase):
    def test_lost_upload_response_resumes_without_repeated_database_writes(self):
        with TemporaryDirectory(dir=Path.cwd()) as tmp:
            root = Path(tmp)
            incoming = root / 'remote' / 'hikyuu_terminal_samples'
            incoming.mkdir(parents=True)
            remote = (root / 'remote' / 'qmt_kline').as_posix()
            control = root / 'capture'
            calendar = evidence()
            day = '2026-10-28'
            capture_and_deliver(daily_source(day), CODE, day, AT, control,
                                lock_factory=lambda _:nullcontext(), deliver=None, stage_only=True)
            sftp = LocalSFTP()
            sftp.lose_rename_response = True
            def upload():
                return deliver_staged(CODE, day, control, lambda files:deliver_packed(sftp, remote, files))
            delivered = retry_transport(upload, reset=lambda:setattr(sftp, 'lose_rename_response', False),
                                        sleep=lambda _:None)
            bundle = delivered['bundle_sha256']
            archive = incoming / ('packed_' + bundle + '.zip')
            folder = materialize(archive, incoming, dict(trade_day=day, securities=[dict(symbol=CODE)]))
            db = FakeDB()
            kwargs = dict(lock_factory=lambda _:nullcontext(), may_start=lambda:True, execute=True,write_guard=lambda *args:None)
            process(db, folder, bundle, PLAN, calendar, root / 'journal', **kwargs)
            process(db, folder, bundle, PLAN, calendar, root / 'journal', **kwargs)
            self.assertEqual(db.writes, 7)
            self.assertEqual(sftp.renames, 1)
            self.assertTrue(upload()['replay'])

    def test_daily_source_then_closed_weeks_and_month_replay_without_duplicate_rows(self):
        with TemporaryDirectory(dir=Path.cwd()) as tmp:
            root = Path(tmp)
            control = root / 'control'
            calendar = evidence()
            db = FakeDB()
            days = [day for day in calendar['markets']['SH']['days'] if PLAN['start'] <= day <= PLAN['end']]
            self.assertEqual(len(days), 17)
            inputs = []
            for day in days:
                report, raw = collect_candidate(daily_source(day), CODE, day, AT)
                files = bundle_files(report, raw)
                digest = sha(files['bundle.json'])
                folder = root / day
                folder.mkdir()
                for name, value in files.items(): (folder / name).write_bytes(value)
                index = inspect(folder, digest)
                path = control / 'source-index' / day / '600900_SH.json'
                path.parent.mkdir(parents=True, exist_ok=True)
                path.write_text(json.dumps(index), encoding='utf-8')
                result = process(db, folder, digest, PLAN, calendar, control,
                                 lock_factory=lambda _:nullcontext(), may_start=lambda:True, execute=True,write_guard=lambda *args:None)
                self.assertTrue(all(item['status'] == 'PERIOD_VERIFIED' for item in result['periods'][:7]))
                inputs.append((folder, digest))
            self.assertEqual(db.writes, 17 * 7)
            report, raw = capture_closed(closed_source(), CODE, PLAN, calendar, AT)
            files = closed_files(report, raw)
            digest = hashlib.sha256(files['bundle.json']).hexdigest()
            archive = root / ('packed_' + digest + '.zip')
            archive.write_bytes(pack(files))
            result = process_closed(db, archive, digest, PLAN, calendar, control,
                                    lock_factory=lambda _:nullcontext(), may_start=lambda:True, execute=True,write_guard=lambda *args:None)
            self.assertTrue(all(item['status'] == 'PERIOD_VERIFIED' for item in result['periods']))
            self.assertEqual(db.writes, 17 * 7 + 5)
            for folder, daily_sha in inputs:
                process(db, folder, daily_sha, PLAN, calendar, control,
                        lock_factory=lambda _:nullcontext(), may_start=lambda:True, execute=True,write_guard=lambda *args:None)
            process_closed(db, archive, digest, PLAN, calendar, control,
                           lock_factory=lambda _:nullcontext(), may_start=lambda:True, execute=True,write_guard=lambda *args:None)
            self.assertEqual(db.writes, 17 * 7 + 5)
            for rows in db.data.values():
                self.assertEqual(len(rows), len({(row['market'], row['code'], row['date']) for row in rows}))


if __name__ == '__main__':
    unittest.main()
