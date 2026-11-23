"""Pinned SZ index daily import guards and concise console tests."""
import io
import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import Mock, patch

from import_index_day_sz import (EXPECTED_IDENTITY_SHA256, FIELDS, LIVE_TABLE,
                                 STAGE_TABLE, TARGET_FIELDS, console,
                                 load_source, run, table_count)


class IndexDaySZImportTests(unittest.TestCase):
    def flow_patches(self, root, db, expected, *, stage_definitions):
        content = (json.dumps(dict(market='SZ', code='399001', date=1709740800,
                                   open=1, high=2, low=1, close=2,
                                   amount=3, volume=4), separators=(',', ':')) + '\n').encode()
        return (patch('import_index_day_sz.CONTROL', root),
                patch('import_index_day_sz.load_source',
                      return_value=(content, expected, 'source-hash')),
                patch('import_index_day_sz.subprocess.check_output', return_value='{}'),
                patch('import_index_day_sz.MinuteDB', return_value=db),
                patch('import_index_day_sz.source_identity',
                      return_value=([('SZ', '399001')], EXPECTED_IDENTITY_SHA256)),
                patch('import_index_day_sz.validate_schema'),
                patch('import_index_day_sz.pending_mutations', return_value=False),
                patch('import_index_day_sz.schema', return_value=stage_definitions),
                patch('import_index_day_sz.durable_json'))

    def test_source_selection_is_sz_only_and_deterministic(self):
        rows = [
            dict(market='SH', code='000001', date=1709740800, open=1, high=2,
                 low=1, close=2, amount=3, volume=4),
            dict(market='SZ', code='399001', date=1709740800, open=1, high=2,
                 low=1, close=2, amount=3, volume=4),
        ]
        content = ''.join(json.dumps(row, separators=(',', ':')) + '\n'
                          for row in rows).encode()
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            (root / 'candidate.jsonl').write_bytes(content)
            report = dict(status='source-status',
                          candidate_sha256=__import__('hashlib').sha256(content).hexdigest(),
                          candidate_rows=2, identity_sha256='scope',
                          production_writes=False,
                          comparison=dict(counts=dict(exact=1, missing=1,
                                                      conflicting=0, unexpected=0)))
            (root / 'report.json').write_text(json.dumps(report), encoding='utf-8')
            with patch('import_index_day_sz.SOURCE', root), \
                    patch('import_index_day_sz.EXPECTED_FULL_SHA256', report['candidate_sha256']), \
                    patch('import_index_day_sz.EXPECTED_FULL_ROWS', 2), \
                    patch('import_index_day_sz.EXPECTED_SOURCE_STATUS', 'source-status'), \
                    patch('import_index_day_sz.EXPECTED_IDENTITY_SHA256', 'scope'), \
                    patch('import_index_day_sz.EXPECTED_SZ_ROWS', 1), \
                    patch('import_index_day_sz.EXPECTED_COMPARISON',
                          dict(exact=1, missing=1, conflicting=0, unexpected=0)), \
                    patch('import_index_day_sz.DATE_MAX', 1800000000):
                selected, parsed, digest = load_source()
        self.assertEqual(len(parsed), 1)
        self.assertEqual(next(iter(parsed))[:2], ('SZ', '399001'))
        self.assertEqual(hashlib_sha(selected), digest)

    def test_console_omits_detailed_comparisons(self):
        report = dict(status='OK', production_writes=False, mode='preflight',
                      source_rows=3, source_sha256='hash', stage_rows=0,
                      live_rows=0, report_directory='/tmp/report',
                      live_comparison={'missing': 3})
        stream = io.StringIO()
        with patch('sys.stdout', stream):
            console(report)
        output = json.loads(stream.getvalue())
        self.assertNotIn('live_comparison', output)
        self.assertEqual(output['source_rows'], 3)

    def test_field_contract_matches_target_order(self):
        self.assertEqual(FIELDS, ('market', 'code', 'date', *TARGET_FIELDS))

    def test_table_count_rejects_unapproved_table(self):
        with self.assertRaisesRegex(ValueError, 'Unsafe'):
            table_count(None, 'other_table')

    def test_build_marker_stops_before_stage_creation(self):
        expected = {('SZ', '399001', 1709740800): dict(
            open=1, high=2, low=1, close=2, amount=3, volume=4)}
        db = Mock()
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            (root / 'build-attempt.json').write_text('{}', encoding='utf-8')
            patches = self.flow_patches(root, db, expected, stage_definitions=[])
            with patches[0], patches[1], patches[2], patches[3], patches[4], \
                    patches[5], patches[6], patches[7], patches[8], \
                    patch('import_index_day_sz.table_rows', return_value={}), \
                    patch('import_index_day_sz.create_stage') as create, \
                    patch('sys.stdout', io.StringIO()):
                with self.assertRaisesRegex(ValueError, 'Earlier stage insert attempt'):
                    run('build')
        create.assert_not_called()
        db.request.assert_not_called()

    def test_publish_rejects_rows_outside_approved_stage_scope(self):
        expected = {('SZ', '399001', 1709740800): dict(
            open=1, high=2, low=1, close=2, amount=3, volume=4)}
        db = Mock()

        def rows(_db, table, _keys):
            return expected if table == STAGE_TABLE else {}

        with tempfile.TemporaryDirectory() as directory:
            patches = self.flow_patches(Path(directory), db, expected,
                                         stage_definitions=[{'engine': 'MergeTree'}])
            with patches[0], patches[1], patches[2], patches[3], patches[4], \
                    patches[5], patches[6], patches[7], patches[8], \
                    patch('import_index_day_sz.table_rows', side_effect=rows), \
                    patch('import_index_day_sz.table_count', return_value=2), \
                    patch('sys.stdout', io.StringIO()):
                with self.assertRaisesRegex(ValueError, 'outside the approved SZ scope'):
                    run('publish')
        db.request.assert_not_called()

    def test_publish_appends_verified_stage_once(self):
        expected = {('SZ', '399001', 1709740800): dict(
            open=1, high=2, low=1, close=2, amount=3, volume=4)}
        db = Mock()
        published = {'value': False}

        def rows(_db, table, _keys):
            if table == STAGE_TABLE:
                return expected
            if table == LIVE_TABLE:
                return expected if published['value'] else {}
            raise AssertionError(table)

        def request(sql, *, write=False, query_id=None):
            self.assertTrue(write)
            self.assertTrue(query_id.startswith('hikyuu-index-day-sz-publish-'))
            self.assertEqual(sql, 'INSERT INTO hku_data.day_k (' + ','.join(FIELDS)
                             + ') SELECT ' + ','.join(FIELDS)
                             + ' FROM hku_data.index_day_sz_stage_20261015')
            published['value'] = True

        db.request.side_effect = request
        with tempfile.TemporaryDirectory() as directory:
            patches = self.flow_patches(Path(directory), db, expected,
                                         stage_definitions=[{'engine': 'MergeTree'}])
            with patches[0], patches[1], patches[2], patches[3], patches[4], \
                    patches[5], patches[6], patches[7], patches[8], \
                    patch('import_index_day_sz.table_rows', side_effect=rows), \
                    patch('import_index_day_sz.table_count', return_value=1), \
                    patch('sys.stdout', io.StringIO()):
                report = run('publish')
        self.assertEqual(report['status'], 'INDEX_DAY_SZ_PUBLISHED_SQL_VERIFIED')
        self.assertEqual(db.request.call_count, 1)


def hashlib_sha(content):
    import hashlib
    return hashlib.sha256(content).hexdigest()


if __name__ == '__main__':
    unittest.main()
