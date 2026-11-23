from contextlib import redirect_stdout
import datetime as dt
import io
import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import Mock, patch
from urllib.error import HTTPError

import prepare_hikyuu_tdx_extended_additions as task
from hikyuu_daily_incremental import encode_rowbinary, epoch_from_stamp


IDENTITY = dict(market='SH', code='600001', kind='EQUITY', type=1)
PERIOD = dict(name='DAY', target_table='day_k')


def payload(day, price=1000):
    return (epoch_from_stamp(int(day.replace('-', ''))*10000), price, price+1, price-1, price, 10000, 100000)


def binary(values, name='DAY', identity=IDENTITY):
    return encode_rowbinary(dict(zip(task.FIELDS, (identity['market'], identity['code'], *values))), name)


def save(path, value):
    path.write_text(json.dumps(value), encoding='utf-8')


class AdditionTests(unittest.TestCase):
    def test_source_validation_rehashes_files_and_rejects_tampering(self):
        with tempfile.TemporaryDirectory(dir=Path.cwd()) as directory:
            root = Path(directory)
            source, inventory = root/'run_source', root/'inventory'
            source.mkdir()
            inventory.mkdir()
            save(inventory/'evidence-sha256.json', {})
            save(source/'scope.json', [IDENTITY])
            save(source/'report.json', dict(status=task.SOURCE_SUCCESS, production_writes=False,
                source_errors=0, source_only=True, captured_through='2026-10-21'))
            policy = dict(source_policy='NATIVE_TDX_FULL_AVAILABLE_HISTORY_NO_LOCAL_AGGREGATION',
                database_writes=False, official_module_sha256=task.MODULE_SHA256,
                inventory_directory=str(inventory), captured_through='2026-10-21',
                inventory_manifest_sha256=task.sha256_file(inventory/'evidence-sha256.json'),
                capture_script_sha256=task.sha256_file(task.ROOT/'scripts/verify/collect_hikyuu_tdx_extended_history.py'),
                encoding_contract_sha256=task.sha256_file(task.ROOT/'historical/hikyuu/migration/hikyuu_daily_incremental.py'),
                registry_sha256=task.sha256_file(task.ROOT/'historical/hikyuu/migration/hikyuu_daily_periods.json'))
            save(source/'source-policy.json', policy)
            manifest = {}
            for name in task.NAMES:
                period = source/name.lower()
                period.mkdir()
                files = {}
                for suffix in ('.raw.jsonl.gz', '.rowbinary', '.issues.jsonl.gz'):
                    path = period/('sh600001'+suffix)
                    path.write_bytes(b'')
                    files[path.name] = dict(bytes=0, sha256=task.sha256_file(path))
                receipt = dict(period=name, market='SH', code='600001', kind='EQUITY',
                    status='SOURCE_EMPTY', rows=0, first=None, last=None, rejected={}, files=files)
                (period/'receipts.jsonl').write_text(json.dumps(receipt)+'\n', encoding='utf-8')
                manifest[name.lower()+'/receipts.jsonl'] = task.sha256_file(period/'receipts.jsonl')
            save(source/'receipts-sha256.json', manifest)
            with patch.object(task, 'SOURCE_ROOT', root), patch.object(task, 'read_inventory', return_value=([IDENTITY], '2026-10-21')):
                _, _, receipts = task.validate_sources(source)
                self.assertEqual(set(receipts), set(task.NAMES))
                (source/'day/sh600001.rowbinary').write_bytes(b'changed')
                with self.assertRaisesRegex(ValueError, 'Source file changed'):
                    task.validate_sources(source)

    def test_exact_source_values_are_the_only_values_in_missing_candidate(self):
        older, existing = payload('1992-01-02'), payload('2026-10-21')
        conflicts, out = io.StringIO(), io.BytesIO()
        record = task.compare_identity({older[0]:older, existing[0]:existing}, [existing],
                                       IDENTITY, 'DAY', conflicts, out)
        self.assertEqual(record['missing'], 1)
        self.assertEqual(record['exact'], 1)
        self.assertEqual(out.getvalue(), binary(older))
        self.assertEqual(conflicts.getvalue(), '')

    def test_conflicting_or_duplicate_existing_keys_are_never_appended(self):
        source = payload('2026-10-21')
        different = payload('2026-10-21', 1001)
        for live in ([different], [source, source], [source, different]):
            with self.subTest(live=live):
                conflicts, out = io.StringIO(), io.BytesIO()
                result = task.compare_identity({source[0]:source}, live, IDENTITY, 'DAY', conflicts, out)
                self.assertEqual(result['missing'], 0)
                self.assertEqual(result['conflicting'], 1)
                self.assertEqual(out.getvalue(), b'')
                detail = json.loads(conflicts.getvalue())
                self.assertEqual(detail['action'], 'KEEP_EXISTING_NO_OVERWRITE')
                self.assertEqual(len(detail['live']), len(live))

    def test_old_or_empty_tdx_reply_leaves_live_tail_intact(self):
        old, recent = payload('2021-10-11'), payload('2026-10-21')
        for source, behind, empty in (({old[0]:old}, True, False), ({}, False, True)):
            with self.subTest(source=source):
                out = io.BytesIO()
                result = task.compare_identity(source, [old, recent], IDENTITY, 'DAY', io.StringIO(), out)
                self.assertEqual(result['source_behind_live'], behind)
                self.assertEqual(result['source_empty_with_live'], empty)
                self.assertEqual(result['live_last'], '2026-10-21')
                self.assertEqual(out.getvalue(), b'')
                self.assertGreater(result['live_only'], 0)

    def test_live_fingerprint_is_order_independent_but_tracks_multiplicity(self):
        one, two = payload('2026-10-20'), payload('2026-10-21')
        def digest(live):
            return task.compare_identity({}, live, IDENTITY, 'DAY', io.StringIO(), io.BytesIO())['live_before_sha256']
        self.assertEqual(digest([one, two]), digest([two, one]))
        self.assertNotEqual(digest([one, two]), digest([one, two, two]))

    def test_decoder_checks_width_identity_order_and_receipt_boundaries_for_both_formats(self):
        values = [payload('1992-01-02'), payload('2026-10-21')]
        with tempfile.TemporaryDirectory(dir=Path.cwd()) as directory:
            path = Path(directory)/'source.bin'
            receipt = dict(rows=2, first=199201020000, last=202610210000)
            for name in ('DAY', 'WEEK'):
                with self.subTest(name=name):
                    path.write_bytes(b''.join(binary(value, name) for value in values))
                    self.assertEqual(list(task.decode_source(path, name, IDENTITY, receipt).values()), values)
                    path.write_bytes(path.read_bytes()[:-1])
                    with self.assertRaises(ValueError):
                        task.decode_source(path, name, IDENTITY, receipt)
                    for changed in ([values[1], values[0]], [values[0], values[0]]):
                        path.write_bytes(b''.join(binary(value, name) for value in changed))
                        with self.assertRaises(ValueError):
                            task.decode_source(path, name, IDENTITY, receipt)
                    path.write_bytes(b''.join(binary(value, name) for value in values))
                    with self.assertRaises(ValueError):
                        task.decode_source(path, name, dict(IDENTITY, market='SZ'), receipt)

    def test_comparison_queries_never_use_qmt_or_unapproved_tables_and_bound_cutoff(self):
        query = task.live_query(PERIOD, 'SZ', ['000001'], '2026-10-21')
        self.assertTrue(query.startswith('SELECT '))
        self.assertIn("PREWHERE market='SZ' AND code IN ('000001')", query)
        self.assertIn("toDateTime('2026-10-22 00:00:00','Asia/Shanghai')", query)
        self.assertNotIn('qmt', query)
        with self.assertRaises(ValueError):
            task.live_query(dict(name='DAY', target_table='factor_day'), 'SZ', ['000001'], '2026-10-21')
        with self.assertRaises(ValueError):
            task.live_query(dict(name='DAY', target_table='year_k'), 'SZ', ['000001'], '2026-10-21')

    def test_split_retry_only_for_confirmed_read_row_limit(self):
        def query(sql, **kwargs):
            self.assertEqual(kwargs, dict(max_rows_to_read=50000000))
            if "'000001','000002'" in sql:
                raise HTTPError('http://localhost', 500, 'limit', {}, io.BytesIO(b'Code: 158. TOO_MANY_ROWS'))
            return []
        db = Mock(rows=Mock(side_effect=query))
        self.assertEqual(task.read_live(db, PERIOD, 'SZ', ['000001', '000002'], '2026-10-21'), [])
        self.assertEqual(db.rows.call_count, 3)
        db.rows = Mock(side_effect=HTTPError('http://localhost', 401, 'auth', {}, io.BytesIO(b'Unauthorized')))
        with self.assertRaises(ValueError):
            task.read_live(db, PERIOD, 'SZ', ['000001', '000002'], '2026-10-21')
        self.assertEqual(db.rows.call_count, 1)

    def test_end_to_end_plan_is_review_only_and_additions_preserve_source_bytes(self):
        old, recent = payload('1992-01-02'), payload('2026-10-21')
        def rows(query, **_kwargs):
            if 'FROM hku_base.stock' in query:
                return [dict(IDENTITY, name='test', valid=1, startDate=20240307, endDate=99999999)]
            return [dict(code='600001', payloads=[recent])]
        db = Mock(rows=Mock(side_effect=rows))
        columns = [('market','FixedString(2)'),('code','FixedString(6)'),('date','DateTime'),
                   ('open','UInt32'),('high','UInt32'),('low','UInt32'),('close','UInt32'),('amount','UInt64'),('volume','UInt64')]
        schema = dict(columns=[dict(table='day_k', name=name, type=kind) for name,kind in columns])
        with tempfile.TemporaryDirectory(dir=Path.cwd()) as directory:
            root = Path(directory)
            (root/'source').mkdir()
            save(root/'source/source-policy.json', {})
            (root/'out').mkdir()
            with patch.object(task, 'validate_sources', return_value=([IDENTITY], '2026-10-21', {'DAY':{('SH','600001'): {}}})), \
                    patch.object(task, 'enabled_periods', return_value=[PERIOD]), \
                    patch.object(task, 'schema_snapshot', return_value=schema), \
                    patch.object(task, 'decode_source', return_value={old[0]:old, recent[0]:recent}), \
                    patch.object(task, 'durable_json', side_effect=save), redirect_stdout(io.StringIO()):
                result = task.run(db, root/'source', root/'out')
            self.assertEqual(result['missing_rows'], 1)
            self.assertFalse(result['production_writes'])
            plan = json.loads((root/'out/plan.json').read_text())
            self.assertFalse(plan['automatic_publication_allowed'])
            self.assertEqual(plan['action'], 'ADD_MISSING_KEYS_KEEP_ALL_EXISTING_VALUES')
            self.assertEqual(plan['metadata_start_date_review'][0]['earliest_added_data_date'], 19920102)
            self.assertEqual(plan['metadata_start_date_review'][0]['current']['startDate'], 20240307)
            self.assertEqual((root/'out'/plan['batches'][0]['file']).read_bytes(), binary(old))
            db.request.assert_not_called()


if __name__=='__main__':
    unittest.main()
