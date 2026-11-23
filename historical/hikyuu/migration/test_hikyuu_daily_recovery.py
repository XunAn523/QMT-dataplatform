"""Automatic restarts must respect durable, unfinished production writes."""
import json
from pathlib import Path
import tempfile
import unittest
from unittest import mock
from types import SimpleNamespace

import run_hikyuu_daily_incremental as runner
import publish_hikyuu_daily_incremental as publisher
from hikyuu_daily_recovery import DailyStageError, assert_no_unresolved_writes
import test_hikyuu_long_period_progress as progress_fixture


def save(path, value):
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(value), encoding='utf-8')


class DailyRecoveryTests(unittest.TestCase):
    def test_completed_and_same_plan_receipts_do_not_block_manual_reconciliation(self):
        with tempfile.TemporaryDirectory(dir=Path.cwd()) as directory:
            root = Path(directory)
            marker = root / 'publish-attempts/old-plan/day/2026-10-19-equity.json'
            save(marker, {'status': 'SEND_PENDING_OR_ATTEMPTED'})
            assert_no_unresolved_writes(root, kline_plan='old-plan')
            with self.assertRaises(DailyStageError):
                assert_no_unresolved_writes(root, kline_plan='new-plan')
            save(root / 'publishes/run_a/report.json', dict(
                status='HIKYUU_DAILY_PUBLISHED_AND_EXACTLY_VERIFIED',
                plan_sha256='old-plan', production_writes=True))
            reference = root / 'reference-updates/plans/run_ref'
            save(reference / 'publish-attempt.json', {'status': 'PUBLISHED_AND_EXACTLY_VERIFIED'})
            save(reference / 'report.json', {'plan_sha256': 'reference-plan'})
            save(reference / 'publish.json', dict(
                status='HIKYUU_DAILY_REFERENCE_UPDATES_PUBLISHED_AND_EXACTLY_VERIFIED',
                plan_sha256='reference-plan'))
            assert_no_unresolved_writes(root)

    def test_pending_kline_send_blocks_a_new_plan_before_reference_writes(self):
        with tempfile.TemporaryDirectory(dir=Path.cwd()) as directory:
            root = Path(directory)
            save(root / 'publish-attempts/old-plan/day/2026-10-19-equity.json',
                 {'status': 'SEND_PENDING_OR_ATTEMPTED'})
            with mock.patch.object(runner, 'CONTROL', root), \
                    mock.patch.object(runner, 'sync_reference_updates') as reference, \
                    mock.patch.object(runner, 'prepare') as prepare:
                with self.assertRaisesRegex(ValueError, 'Unresolved'):
                    runner.run(execute=True)
                reference.assert_not_called()
                prepare.assert_not_called()

    def test_pending_reference_write_blocks_before_source_probe(self):
        with tempfile.TemporaryDirectory(dir=Path.cwd()) as directory:
            root = Path(directory)
            save(root / 'reference-updates/plans/run_a/publish-attempt.json',
                 {'status': 'WRITE_PENDING_OR_ATTEMPTED'})
            with mock.patch.object(runner, 'CONTROL', root), \
                    mock.patch.object(runner, 'auth_and_db') as auth:
                with self.assertRaisesRegex(ValueError, 'Unresolved'):
                    runner.pending_source_dates()
                auth.assert_not_called()

    def test_real_publisher_failures_preserve_stage_and_prevent_new_automatic_plans(self):
        fixture = progress_fixture.LongPeriodProgressTests()
        for fault, stage, writes in (
                ('preflight', 'kline_preflight', False),
                ('send', 'kline_publish', None),
                ('client', 'client_verify', True),
                ('watermark', 'market_watermark', True)):
            with self.subTest(fault=fault), tempfile.TemporaryDirectory(dir=Path.cwd()) as directory:
                root = Path(directory)
                progress_fixture.baseline_receipts(root / 'native')
                prepared, _, _, _ = fixture.run_prepare(root)
                seen = set()

                def target(kind, db, period, day, item):
                    key = (kind, period['name'], day)
                    state = 'EXACT' if key in seen else 'EMPTY'
                    seen.add(key)
                    return {'state': state}

                failure = TimeoutError('injected failure')
                auth = mock.Mock(return_value=({}, mock.Mock(
                    rows=mock.Mock(return_value=[{'timezone': 'Asia/Shanghai'}]))))
                if fault == 'preflight':
                    auth.side_effect = failure
                sender = mock.Mock(side_effect=failure if fault == 'send' else None)
                client = mock.Mock(return_value=60,
                                   side_effect=failure if fault == 'client' else None)
                watermark = mock.Mock(side_effect=failure if fault == 'watermark' else None)
                with mock.patch.dict('sys.modules', fcntl=SimpleNamespace(
                        flock=lambda *a: None, LOCK_EX=1, LOCK_NB=2)), \
                        mock.patch.multiple(
                            publisher, CONTROL=root / 'daily', durable_json=save,
                            auth_and_db=auth,
                            current_schema_hash=mock.Mock(return_value='fixture'),
                            pending_mutations=mock.Mock(),
                            equity_target_state=lambda *a: target('equity', *a),
                            index_target_state=lambda *a: target('index', *a),
                            send_rowbinary=sender, client_verify=client,
                            advance_market_last_date=watermark):
                    with self.assertRaises(DailyStageError) as caught:
                        publisher.publish(prepared['report_directory'], emit=False)
                report = caught.exception.report
                self.assertEqual(report['failed_stage'], stage)
                self.assertIs(report['production_writes'], writes)
                self.assertEqual(report['accepted_dates'], ['2026-10-19'])
                self.assertTrue(Path(report['report_directory'], 'report.json').is_file())
                if fault == 'preflight':
                    sender.assert_not_called()
                    assert_no_unresolved_writes(root / 'daily')
                else:
                    with mock.patch.object(runner, 'CONTROL', root / 'daily'), \
                            mock.patch.object(runner, 'sync_reference_updates') as refs:
                        with self.assertRaises(DailyStageError):
                            runner.run(execute=True)
                        refs.assert_not_called()

    def test_reference_preflight_failure_is_known_to_have_no_writes(self):
        from contextlib import nullcontext
        with mock.patch.object(runner, 'reference_writer_lock', return_value=nullcontext()), \
                mock.patch.object(runner, 'auth_and_db', return_value=({}, object())), \
                mock.patch.object(runner, 'preflight_reference_updates',
                                  side_effect=ValueError('source changed')):
            with self.assertRaises(DailyStageError) as caught:
                runner.sync_reference_updates()
        self.assertFalse(caught.exception.report['production_writes'])
        self.assertEqual(caught.exception.report['failed_stage'], 'metadata_preflight')


if __name__ == '__main__':
    unittest.main()
