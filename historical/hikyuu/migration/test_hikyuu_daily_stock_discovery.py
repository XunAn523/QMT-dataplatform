from contextlib import nullcontext
import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import Mock, patch

import hikyuu_daily_stock_discovery as task
import sync_hikyuu_daily_stock_metadata as writer
import run_hikyuu_daily_incremental as runner
from hikyuu_daily_recovery import DailyStageError, assert_no_unresolved_writes
from test_sync_hikyuu_daily_stock_metadata import FakeDB, observation


def save(path, value):
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(value), encoding='utf-8')


def registry():
    return dict(schema_version=3, policy=task.POLICY, watermark=20261015,
                reviewed_at='2026-10-16', entries=[dict(
                    market='BJ', code='920196', name='南方乳业', type=11,
                    valid=1, startDate=20261016, endDate=99999999,
                    official_names=['南方乳业'])])


class DiscoveryTests(unittest.TestCase):
    def discover(self, ipo=20261021, live=None, code='920296', returned_code=None):
        api = Mock()
        api.get_finance_info.return_value = dict(
            code=returned_code if returned_code is not None else code, market=2, ipo_date=ipo)
        db = Mock()
        db.rows.side_effect = [live or [], [dict(market='BJ', codepre='920', type=11)]]
        with patch.object(task, 'official_directory', return_value={('BJ', code): 'N文峰'}), \
                patch.object(task, 'connect_tdx', return_value=api), \
                patch('prepare_hikyuu_daily_incremental.market_watermark', return_value=({}, 20261020)):
            result = task.discover(db, '2026-10-21')
        if not live:
            api.get_finance_info.assert_called_once_with(2, code)
            api.disconnect.assert_called_once()
        return result

    def test_new_listing_without_code_specific_approval(self):
        result, held = self.discover()
        self.assertEqual(result['entries'][0]['startDate'], 20261021)
        self.assertEqual(result['entries'][0]['name'], 'N文峰')
        self.assertEqual(held, [])

    def test_observed_bj_listing_is_after_current_server_watermark(self):
        api = Mock()
        api.get_finance_info.return_value = dict(
            market=2, code='920085', ipo_date=20261106)
        db = Mock()
        db.rows.side_effect = [[], [dict(market='BJ', codepre='920', type=11)]]
        with patch.object(task, 'official_directory', return_value={('BJ', '920085'): 'N森峰'}), \
                patch.object(task, 'connect_tdx', return_value=api), \
                patch('prepare_hikyuu_daily_incremental.market_watermark',
                      return_value=({}, 20261027)):
            result, held = task.discover(db, '2026-11-09')
        self.assertEqual([(row['market'], row['code'], row['startDate'])
                          for row in result['entries']], [('BJ', '920085', 20261106)])
        self.assertEqual(held, [])

    def test_existing_identity_is_not_renamed_or_rewritten(self):
        result, held = self.discover(live=[dict(market='BJ', code='920296')])
        self.assertEqual(result['entries'], [])

    def test_future_listing_is_held_and_old_missing_listing_requires_backfill(self):
        result, held = self.discover(ipo=20261022)
        self.assertEqual(result['entries'], [])
        self.assertEqual(len(held), 1)
        with self.assertRaisesRegex(ValueError, 'backfill required'):
            self.discover(ipo=20261020)

    def test_bad_identity_or_date_never_admitted(self):
        for kw in ({'returned_code': '\0'*6}, {'ipo': 0}, {'ipo': 20260230}):
            with self.subTest(kw=kw), self.assertRaises(ValueError):
                self.discover(**kw)

    def test_prefix_is_unambiguous_and_preserves_equity_scope(self):
        rules = [dict(market='SH', codepre='6', type=1), dict(market='SH', codepre='688', type=9)]
        self.assertEqual(task.classify('SH', '688001', rules), 9)
        with self.assertRaises(ValueError):
            task.classify('SH', '688001', rules + [dict(market='SH', codepre='688', type=1)])

    def test_real_metadata_publisher_accepts_dynamic_evidence_and_journals(self):
        for fail in (False, True):
            with self.subTest(fail=fail), tempfile.TemporaryDirectory(dir=Path.cwd()) as directory:
                root, db = Path(directory), FakeDB(fail=fail)
                def inspect(*args):
                    return observation('EXACT' if db.rows_by_key else 'MISSING')
                with patch.object(writer, 'CONTROL', root), patch.object(writer, 'durable_json', save), \
                        patch.object(writer, 'inspect', side_effect=inspect), \
                        patch.object(writer, 'writer_lock', return_value=nullcontext()), \
                        patch.object(task, 'verify_source'):
                    plan = writer.preflight(db=db, automatic_registry=registry(), emit=False)
                    loaded, _ = writer.load_plan(plan['report_directory'])
                    self.assertEqual(loaded['automatic_registry'], registry())
                    if fail:
                        with self.assertRaises(TimeoutError):
                            writer.publish(plan['report_directory'], db=db, emit=False)
                        with self.assertRaises(DailyStageError):
                            assert_no_unresolved_writes(root)
                    else:
                        result = writer.publish(plan['report_directory'], db=db, emit=False)
                        self.assertEqual(result['inserted_rows'], 1)
                        self.assertEqual(db.sends, 1)
                        assert_no_unresolved_writes(root)
                        import audit_hikyuu_daily_release as audit
                        with patch.object(audit, 'CONTROL', root):
                            self.assertEqual(set(audit.published_stock_additions()), {('BJ', '920196')})

    def test_source_change_before_insert_blocks_without_send(self):
        with tempfile.TemporaryDirectory(dir=Path.cwd()) as directory:
            root, db = Path(directory), FakeDB()
            with patch.object(writer, 'CONTROL', root), patch.object(writer, 'durable_json', save), \
                    patch.object(writer, 'inspect', return_value=observation()), \
                    patch.object(writer, 'writer_lock', return_value=nullcontext()), \
                    patch.object(task, 'verify_source', side_effect=ValueError('source changed')):
                plan = writer.preflight(db=db, automatic_registry=registry(), emit=False)
                with self.assertRaisesRegex(ValueError, 'source changed'):
                    writer.publish(plan['report_directory'], db=db, emit=False)
                self.assertEqual(db.sends, 0)
                self.assertEqual(list(root.glob('stock-metadata-attempts/*.json')), [])

    def test_round2_preflight_and_publish_pin_the_same_bar_source(self):
        with tempfile.TemporaryDirectory(dir=Path.cwd()) as directory:
            root, db = Path(directory), FakeDB()
            connector = Mock()
            def inspect(*args, **kwargs):
                self.assertIs(kwargs.get('coverage_connector'), connector)
                return observation('EXACT' if db.rows_by_key else 'MISSING')
            with patch.object(writer, 'CONTROL', root), patch.object(writer, 'durable_json', save), \
                    patch.object(writer, 'inspect', side_effect=inspect), \
                    patch.object(writer, 'writer_lock', return_value=nullcontext()), \
                    patch.object(task, 'verify_source'):
                result=writer.preflight(db=db, automatic_registry=registry(), emit=False,
                                        coverage_connector=connector)
                loaded,_=writer.load_plan(result['report_directory'])
                self.assertEqual(loaded['source_policy'], 'TDX_ROUND2_NATIVE_BARS_V1')
                with self.assertRaisesRegex(ValueError,'source policy changed'):
                    writer.publish(result['report_directory'],db=db,emit=False)
                self.assertEqual(db.sends,0)
                published=writer.publish(result['report_directory'],db=db,emit=False,
                                         coverage_connector=connector)
                self.assertEqual(published['inserted_rows'],1)
                self.assertEqual(db.sends,1)

    def test_receipt_failure_after_send_cannot_be_reported_as_no_write(self):
        with tempfile.TemporaryDirectory(dir=Path.cwd()) as directory:
            root, db = Path(directory), FakeDB()
            def durable(path, value):
                if value.get('status') == 'INSERT_SQL_VERIFIED':
                    raise OSError('disk failure while clearing attempt')
                save(path, value)
            with patch.object(writer, 'CONTROL', root), patch.object(writer, 'durable_json', durable), \
                    patch.object(writer, 'inspect', return_value=observation()), \
                    patch.object(writer, 'writer_lock', return_value=nullcontext()), \
                    patch.object(task, 'verify_source'):
                plan = writer.preflight(db=db, automatic_registry=registry(), emit=False)
                with self.assertRaises(OSError):
                    writer.publish(plan['report_directory'], db=db, emit=False)
                self.assertEqual(db.sends, 1)
                report = json.loads(next(root.glob('stock-metadata-publishes/run_*/report.json')).read_text())
                self.assertTrue(report['production_writes'])
                with self.assertRaises(DailyStageError):
                    assert_no_unresolved_writes(root)

    def test_watermark_change_rejects_before_refreshing_sources(self):
        with patch('prepare_hikyuu_daily_incremental.market_watermark', return_value=({}, 20261016)), \
                patch.object(task, 'official_directory') as source:
            with self.assertRaisesRegex(ValueError, 'watermark changed'):
                task.verify_source(registry(), Mock())
            source.assert_not_called()

    def test_success_notification_names_new_directory_rows(self):
        from hikyuu_daily_wecom import message_for
        report = dict(status='HIKYUU_DAILY_METADATA_PUBLISHED_AND_EXACTLY_VERIFIED',
                      stock_directory=dict(inserted_rows=1))
        self.assertIn('证券目录：新增股票 1', message_for(report))

    def test_directory_sync_precedes_references_and_preserves_writes_on_failure(self):
        events = []
        def directory(through):
            events.append('directory')
            return dict(production_writes=True, inserted_rows=1)
        def reference():
            events.append('reference')
            raise DailyStageError(dict(status='HIKYUU_DAILY_RUN_STOPPED_REQUIRES_REVIEW',
                production_writes=False, failed_stage='metadata_preflight'))
        with patch.object(runner, 'assert_no_unresolved_writes'), \
                patch.object(runner, 'sync_stock_directory', side_effect=directory), \
                patch.object(runner, 'sync_reference_updates', side_effect=reference), \
                patch.object(runner, 'publish') as publish:
            result = runner.run_stock_index('2026-10-21', True)
        self.assertEqual(events, ['directory', 'reference'])
        self.assertTrue(result['production_writes'])
        self.assertEqual(result['stock_directory']['inserted_rows'], 1)
        publish.assert_not_called()

    def test_automatic_admission_rejects_missing_official_directory_even_with_bars(self):
        with tempfile.TemporaryDirectory(dir=Path.cwd()) as directory:
            obs = observation()
            obs['official']['approved'][0]['status'] = 'REVIEWED_LISTING_EVIDENCE_FALLBACK'
            with patch.object(writer, 'CONTROL', Path(directory)), patch.object(writer, 'durable_json', save), \
                    patch.object(writer, 'inspect', return_value=obs):
                with self.assertRaisesRegex(ValueError, 'current official directory'):
                    writer.preflight(db=Mock(), automatic_registry=registry(), emit=False)


if __name__ == '__main__':
    unittest.main()
