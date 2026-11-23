from contextlib import nullcontext
from datetime import datetime, timedelta, timezone
import json
import os
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest

from historical.hikyuu.ingest.recent_market_reconcile import (
    PriorityPause, period_bounds, reconcile_closed_period, reconcile_period,
)
from historical.hikyuu.ingest.daily_scratch_publication import digest


ZONE = timezone(timedelta(hours=8))
DAY = '2026-10-28'
CODE = '600900.SH'
BUNDLE = 'a' * 64
EVIDENCE = {'status': 'ENCODED_NOT_APPROVED', 'other_loss_rows': 0}


def long_evidence(value):
    return dict(EVIDENCE, source_rows=1, closed_period_source_verified=True,
                table='week_k', code=CODE, period_start='2026-10-26', period_end='2026-11-01',
                period_row_sha256=digest(value))


def temporary_directory():
    # The Windows sandbox cannot atomically rename in its redirected TEMP.
    return TemporaryDirectory(dir=Path.cwd() if os.name == 'nt' else None)


def row(hour, minute, price=100):
    stamp = int(datetime(2026, 10, 28, hour, minute, tzinfo=ZONE).timestamp())
    return dict(market='SH', code='600900', date=stamp, open=price, high=price,
                low=price, close=price, amount=10, volume=1000)


def period_row(year, month, day):
    value = row(9, 30)
    value['date'] = int(datetime(year, month, day, tzinfo=ZONE).timestamp())
    return value


class FakeDB:
    def __init__(self, rows=()):
        self.data = list(rows)
        self.writes = 0

    def rows(self, sql, **kwargs):
        return sorted((dict(r) for r in self.data), key=lambda r: r['date'])

    def request(self, statement, **kwargs):
        self.writes += 1
        self.data.extend(json.loads(line) for line in statement.splitlines()[1:])


class RecentReconcileTests(unittest.TestCase):
    def call(self, db, root, source, **kwargs):
        evidence = dict(EVIDENCE, source_rows=len(source), candidate_sha256=digest(source))
        return reconcile_period(db, 'min_k', CODE, DAY, source, evidence, root, BUNDLE,
                                lock_factory=lambda table: nullcontext(),
                                may_start=kwargs.pop('may_start', lambda: True),
                                write_guard=kwargs.pop('write_guard',lambda *args:None), **kwargs)

    def test_guard_runs_inside_writer_lock_and_blocks_before_any_database_write(self):
        held=[]
        from contextlib import contextmanager
        @contextmanager
        def lock(_):
            held.append(True)
            try: yield
            finally: held.pop()
        def guard(*_):
            self.assertEqual(held,[True])
            raise ValueError('Prior write requires reconciliation')
        source=[row(9,30)]
        evidence=dict(EVIDENCE,source_rows=len(source),candidate_sha256=digest(source))
        with temporary_directory() as temp:
            db=FakeDB()
            with self.assertRaisesRegex(ValueError,'Prior write'):
                reconcile_period(db,'min_k',CODE,DAY,source,evidence,Path(temp),BUNDLE,
                                 lock_factory=lock,may_start=lambda:True,execute=True,write_guard=guard)
            self.assertEqual(db.writes,0)

    def test_execute_without_cross_run_guard_fails_closed(self):
        source=[row(9,30)]
        evidence=dict(EVIDENCE,source_rows=1,candidate_sha256=digest(source))
        with temporary_directory() as temp:
            db=FakeDB()
            with self.assertRaisesRegex(ValueError,'guard required'):
                reconcile_period(db,'min_k',CODE,DAY,source,evidence,Path(temp),BUNDLE,
                                 lock_factory=lambda _:nullcontext(),may_start=lambda:True,execute=True)
            self.assertEqual(db.writes,0)
            with self.assertRaisesRegex(ValueError,'guard required'):
                reconcile_closed_period(db,'week_k',CODE,'2026-10-30',period_row(2026,11,1),
                    long_evidence(period_row(2026,11,1)),datetime(2026,11,6,tzinfo=ZONE),Path(temp),BUNDLE,
                    lock_factory=lambda _:nullcontext(),may_start=lambda:True,execute=True)
            self.assertEqual(db.writes,0)

    def test_source_gap_is_inserted_once_and_exact_replay_writes_nothing(self):
        with temporary_directory() as temp:
            db = FakeDB([row(9, 30)])
            source = [row(9, 30), row(9, 31)]
            first = self.call(db, Path(temp), source, execute=True)
            again = self.call(db, Path(temp), source, execute=True)
            self.assertEqual((first['inserted_this_run'], db.writes), (1, 1))
            self.assertEqual(again['inserted_this_run'], 0)
            self.assertTrue(again['replay'])
            self.assertEqual(first['after']['identical_rows'], 2)

    def test_existing_conflict_or_target_only_key_never_writes(self):
        for existing in ([row(9, 30, price=101)], [row(9, 29), row(9, 30)]):
            with self.subTest(existing=existing), temporary_directory() as temp:
                db = FakeDB(existing)
                result = self.call(db, Path(temp), [row(9, 30), row(9, 31)], execute=True)
                self.assertEqual(result['status'], 'TARGET_REQUIRES_REVIEW')
                self.assertEqual(db.writes, 0)

    def test_duplicate_target_is_reviewed_even_with_identical_values(self):
        with temporary_directory() as temp:
            db = FakeDB([row(9, 30), row(9, 30)])
            result = self.call(db, Path(temp), [row(9, 30)], execute=True)
            self.assertEqual(result['status'], 'TARGET_REQUIRES_REVIEW')
            self.assertEqual(db.writes, 0)

    def test_preflight_and_priority_pause_do_not_write(self):
        with temporary_directory() as temp:
            db = FakeDB()
            result = self.call(db, Path(temp), [row(9, 30)])
            self.assertEqual(result['status'], 'PREFLIGHT_PASSED')
            with self.assertRaises(PriorityPause):
                self.call(db, Path(temp), [row(9, 30)], execute=True, may_start=lambda: False)
            self.assertEqual(db.writes, 0)

    def test_ambiguous_pending_journal_is_never_retried(self):
        with temporary_directory() as temp:
            journal = Path(temp)
            (journal / 'insert-attempt.json').write_text(json.dumps({'status': 'INSERT_PENDING_OR_ATTEMPTED'}))
            db = FakeDB()
            with self.assertRaisesRegex(ValueError, 'requires reconciliation'):
                self.call(db, journal, [row(9, 30)], execute=True)
            self.assertEqual(db.writes, 0)

    def test_period_buckets_treat_friday_and_sunday_as_same_week(self):
        first, last = period_bounds('week_k', '2026-10-30')
        self.assertEqual((first.isoformat(), last.isoformat()), ('2026-10-26', '2026-11-01'))
        self.assertEqual(period_bounds('week_k', '2026-11-01'), (first, last))

    def test_closed_week_preserves_legacy_friday_label(self):
        with temporary_directory() as temp:
            db = FakeDB([period_row(2026, 10, 30)])
            result = reconcile_closed_period(
                db, 'week_k', CODE, '2026-10-30', period_row(2026, 11, 1), long_evidence(period_row(2026, 11, 1)),
                datetime(2026, 11, 6, tzinfo=ZONE), Path(temp), BUNDLE,
                lock_factory=lambda table: nullcontext(), may_start=lambda: True, execute=True,write_guard=lambda *args:None)
            self.assertEqual(result['status'], 'EXISTING_PERIOD_PRESERVED_UNVERIFIED')
            self.assertEqual(db.writes, 0)

    def test_closed_week_is_inserted_once_and_duplicates_are_reviewed(self):
        with temporary_directory() as temp:
            db = FakeDB()
            args = (db, 'week_k', CODE, '2026-10-30', period_row(2026, 11, 1), long_evidence(period_row(2026, 11, 1)),
                    datetime(2026, 11, 6, tzinfo=ZONE), Path(temp), BUNDLE)
            kwargs = dict(lock_factory=lambda table: nullcontext(), may_start=lambda: True, execute=True,write_guard=lambda *args:None)
            self.assertEqual(reconcile_closed_period(*args, **kwargs)['status'], 'PERIOD_VERIFIED')
            self.assertEqual(reconcile_closed_period(*args, **kwargs)['status'], 'EXISTING_PERIOD_PRESERVED_UNVERIFIED')
            self.assertEqual(db.writes, 1)
            db.data.append(period_row(2026, 10, 30))
            self.assertEqual(reconcile_closed_period(*args, **kwargs)['status'], 'PERIOD_DUPLICATE_REQUIRES_REVIEW')
            self.assertEqual(db.writes, 1)

    def test_open_week_cannot_be_fabricated_as_a_closed_period(self):
        with temporary_directory() as temp:
            with self.assertRaisesRegex(ValueError, 'not closed'):
                reconcile_closed_period(
                    FakeDB(), 'week_k', CODE, '2026-10-30', period_row(2026, 11, 1), long_evidence(period_row(2026, 11, 1)),
                    datetime(2026, 11, 1, tzinfo=ZONE), Path(temp), BUNDLE,
                    lock_factory=lambda table: nullcontext(), may_start=lambda: True, execute=True)


if __name__ == '__main__':
    unittest.main()
