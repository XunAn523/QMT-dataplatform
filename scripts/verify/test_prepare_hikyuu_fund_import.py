"""Fund staging must preserve source bytes and never write formal objects."""
from contextlib import redirect_stdout
import datetime as dt
import hashlib
import io
import json
from pathlib import Path
import re
import struct
import tempfile
from types import SimpleNamespace
import unittest
from unittest import mock

import prepare_hikyuu_fund_import as target


PERIODS = target.period_registry()
BY_NAME = {row['name']: row for row in PERIODS}
IDENTITIES = [dict(market='SH', code='510300'), dict(market='SZ', code='159915')]
DAY = dt.date(2026, 10, 20)


def save(path, value):
    Path(path).write_text(json.dumps(value, ensure_ascii=False, allow_nan=False), encoding='utf-8')


def record(period='1MIN', market='SH', code='510300', stamp=202610201300):
    row = dict(zip(target.FIELDS, (market, code, target.capture.epoch_from_stamp(stamp),
                                   3125, 3126, 3124, 3125, 123456, 321250)))
    return target.capture.encode_rowbinary(row, period)


def binary_receipt(data, first=202610201300, last=202610201300, rows=1):
    return dict(rows=rows, first=first, last=last, day_counts={'2026-10-20': rows} if rows else {},
                files={'rows.rowbinary': dict(bytes=len(data), sha256=hashlib.sha256(data).hexdigest())})


class SourceTests(unittest.TestCase):
    def test_binary_validation_keeps_native_clock_and_checks_all_keys_and_values(self):
        with tempfile.TemporaryDirectory(dir=Path.cwd()) as directory:
            path = Path(directory) / 'rows.rowbinary'
            data = record()
            path.write_bytes(data)
            receipt = binary_receipt(data)
            target.verify_binary(path, BY_NAME['1MIN'], IDENTITIES[0], receipt, DAY)
            with self.assertRaisesRegex(ValueError, 'another security'):
                target.verify_binary(path, BY_NAME['1MIN'], IDENTITIES[1], receipt, DAY)
            path.write_bytes(data + data)
            bad = binary_receipt(data+data, rows=2)
            with self.assertRaisesRegex(ValueError, 'duplicated'):
                target.verify_binary(path, BY_NAME['1MIN'], IDENTITIES[0], bad, DAY)

    def test_day_width_midnight_window_and_ohlc_are_enforced(self):
        with tempfile.TemporaryDirectory(dir=Path.cwd()) as directory:
            path = Path(directory) / 'rows.rowbinary'
            data = record('DAY', stamp=202610200000)
            receipt = binary_receipt(data, first=202610200000, last=202610200000)
            path.write_bytes(data)
            target.verify_binary(path, BY_NAME['DAY'], IDENTITIES[0], receipt, DAY)
            data = record('DAY')
            path.write_bytes(data)
            with self.assertRaisesRegex(ValueError, 'midnight'):
                target.verify_binary(path, BY_NAME['DAY'], IDENTITIES[0], binary_receipt(data), DAY)
            path.write_bytes(record('DAY', stamp=202610210000))
            with self.assertRaisesRegex(ValueError, 'outside the window'):
                target.verify_binary(path, BY_NAME['DAY'], IDENTITIES[0], receipt, DAY)
            values = list(struct.unpack('<2s6sIIIIIQQ', record('DAY', stamp=202610200000)))
            values[4] = 3000  # high below opening
            data = struct.pack('<2s6sIIIIIQQ', *values)
            path.write_bytes(data)
            with self.assertRaisesRegex(ValueError, 'OHLC'):
                target.verify_binary(path, BY_NAME['DAY'], IDENTITIES[0], receipt, DAY)
            path.write_bytes(data[:-1])
            with self.assertRaisesRegex(ValueError, 'record width'):
                target.verify_binary(path, BY_NAME['DAY'], IDENTITIES[0], receipt, DAY)

    def test_first_available_day_is_explicitly_not_a_claim_of_listing_date(self):
        identity = dict(market='SH', code='526090', name='基金', state='MISSING_TARGET', classified_type=5)
        candidate = target.metadata_candidates([identity], [dict(
            market='SH', code='526090', rows=2, first=202610190000)])[0]
        self.assertEqual(candidate['startDate'], 20261019)
        self.assertEqual(candidate['start_date_basis'], 'FIRST_STORED_NATIVE_TDX_DAY_NOT_LISTING_DATE')
        ready = target.metadata_candidates([identity], [dict(market='SH', code='526090', rows=0, first=None)])
        self.assertEqual(ready, [])
        self.assertEqual(target.held_metadata([identity], ready)[0]['code'], '526090')

    def test_stale_late_metadata_date_is_only_previewed_and_earlier_date_is_preserved(self):
        identity = dict(market='SH', code='510300', state='MATCHED', target_start_date=20261015)
        day = dict(market='SH', code='510300', rows=100, first=202403070000)
        changes = target.metadata_date_adjustments([identity], [day])
        self.assertEqual(changes[0]['proposed_startDate'], 20240307)
        self.assertEqual(identity['target_start_date'], 20261015)
        identity['target_start_date'] = 20040401
        self.assertEqual(target.metadata_date_adjustments([identity], [day]), [])

    def test_batch_packing_preserves_byte_order_and_includes_empty_scopes(self):
        with tempfile.TemporaryDirectory(dir=Path.cwd()) as directory:
            root = Path(directory)
            (root / 'packed/batches').mkdir(parents=True)
            entries = []
            for identity in IDENTITIES:
                path = root / 'source/1MIN' / (identity['market']+identity['code'])
                path.mkdir(parents=True)
                data = record(market=identity['market'], code=identity['code'])
                (path / 'rows.rowbinary').write_bytes(data)
                entries.append(dict(**identity, **binary_receipt(data)))
            batches, markets = target.pack_batches(root, root / 'packed', BY_NAME['1MIN'], entries)
            self.assertEqual([row['market'] for row in batches], ['SH', 'SZ'])
            self.assertEqual(markets['BJ'], dict(rows=0, bytes=0, sha256=target.sha256(b'')))
            self.assertEqual((root / 'packed' / batches[0]['file']).read_bytes(), record())
            entries[0]['files']['rows.rowbinary']['sha256'] = 'tampered'
            with self.assertRaisesRegex(ValueError, 'source changed'):
                target.pack_batches(root, root / 'packed', BY_NAME['1MIN'], entries)

    def source_fixture(self, directory):
        root = Path(directory)
        pref = root / 'preflight/run_fixed'
        pref.mkdir(parents=True)
        output = root / 'source'
        output.mkdir()
        identities = []
        for market, count, start in (('SH', 1121, 500000), ('SZ', 1030, 150000)):
            identities.extend(dict(market=market, code=str(start+i), name='基金', state='MATCHED',
                                   classified_type=5, prefix_issue=None, decimal_point=3, volunit=100)
                              for i in range(count))
        identities.extend(dict(market=m, code=c, name=name, state='MISSING_TARGET',
                               classified_type=5, prefix_issue=None, decimal_point=3, volunit=100)
                          for (m, c), name in target.MISSING_REVIEWED.items())
        identities.sort(key=lambda row: (row['market'], row['code']))
        hashes = {}
        for name in target.capture.SNAPSHOT_FILES:
            save(pref / name, {})
            hashes[name] = target.capture.sha256_file(pref / name)
        plan = dict(source_policy=target.capture.SOURCE_POLICY,
                    local_kline_aggregation_allowed=False, target_start='2024-03-07',
                    completed_through='2026-10-20', periods=PERIODS, identities=identities,
                    collector_sha256=target.capture.sha256_file(Path(target.capture.__file__)),
                    official_module_sha256='official', preflight_directory=str(pref),
                    preflight_files_sha256=hashes,
                    encoding_sha256=target.capture.sha256_file(target.capture.discovery.ROOT /
                                    'historical/hikyuu/migration/hikyuu_daily_incremental.py'),
                    native_selection_sha256=target.capture.sha256_file(target.capture.discovery.ROOT /
                                    'historical/hikyuu/migration/prepare_hikyuu_direct_tdx_backfill.py'))
        save(output / 'capture-plan.json', plan)
        report = dict(status='HIKYUU_FUND_TDX_HISTORY_CAPTURED_NOT_PUBLISHED', production_writes=False,
                      source_errors=0, rejected_rows=0, retained_issue_rows=0, completed_through='2026-10-20',
                      plan_sha256=target.capture.sha256_file(output / 'capture-plan.json'))
        save(output / 'report.json', report)
        return output, pref.parent, plan, report

    def test_complete_captured_scope_and_units_are_required(self):
        with tempfile.TemporaryDirectory(dir=Path.cwd()) as directory:
            source, parent, plan, report = self.source_fixture(directory)
            with mock.patch.object(target, 'SOURCE', source), \
                    mock.patch.object(target.capture.discovery, 'CONTROL', parent), \
                    mock.patch.object(target.capture, 'official_module_hash', return_value='official'):
                self.assertEqual(len(target.checked_source(source)[0]['identities']), 2161)
                plan['identities'][0]['volunit'] = 1
                save(source / 'capture-plan.json', plan)
                report['plan_sha256'] = target.capture.sha256_file(source / 'capture-plan.json')
                save(source / 'report.json', report)
                with self.assertRaisesRegex(ValueError, 'scope, types or units'):
                    target.checked_source(source)

    def test_key_filter_rejects_duplicates_and_injection(self):
        for identities in ([IDENTITIES[0], IDENTITIES[0]], [dict(market='SH', code="1';DROP")]):
            with self.assertRaisesRegex(ValueError, 'Unsafe'):
                target.key_filter(identities)


class StageDatabase:
    def __init__(self):
        self.meta, self.data, self.writes = {}, {}, []
        self.auth = dict(url='http://127.0.0.1:8123', usr='test', pwd='test')
        self.fail_after_insert = self.fail_after_create = False

    def rows(self, sql):
        if 'FROM system.tables' in sql:
            return list(self.meta.values())
        if 'FROM system.columns' in sql:
            name = re.search("`table`='([^']+)'", sql)[1]
            columns = target.COLUMNS if name != target.STAGES['DAY'] else [
                ('market', 'FixedString(2)'), ('code', 'FixedString(6)'), *target.COLUMNS[2:]]
            return [dict(name=name, type=kind) for name, kind in columns]
        raise AssertionError('Unexpected SQL: ' + sql)

    def post(self, db, table, *, source_table=None, path=None, query_id):
        if table not in target.STAGES.values():
            raise AssertionError('Formal table write attempted')
        self.writes.append((table, source_table, path))
        if source_table is not None:
            self.meta[table] = dict(name=table, uuid='owned-'+table, engine='MergeTree')
            self.data[table] = []
            if self.fail_after_create:
                self.fail_after_create = False
                raise OSError('lost CREATE response')
        else:
            fmt = '<2s6sIIIIIQQ' if table == target.STAGES['DAY'] else '<B2sB6sIIIIIQQ'
            width = struct.calcsize(fmt)
            data = Path(path).read_bytes()
            for offset in range(0, len(data), width):
                payload = data[offset:offset+width]
                values = struct.unpack(fmt, payload)
                market, code, date = (values[:3] if table == target.STAGES['DAY'] else
                                      (values[1], values[3], values[4]))
                self.data[table].append((market.decode(), code.decode(), date, payload))
            if self.fail_after_insert:
                self.fail_after_insert = False
                raise OSError('lost INSERT response')

    def rowbinary(self, db, sql):
        table = re.search(r'FROM hku_data\.([a-z0-9_]+)', sql)[1]
        rows = self.data[table]
        keys = re.findall(r"\('([A-Z]+)','([0-9]+)'\)", sql)
        if keys:
            rows = [row for row in rows if row[:2] in keys]
        elif "WHERE market='" in sql:
            market = re.search("WHERE market='([A-Z]+)'", sql)[1]
            rows = [row for row in rows if row[0] == market]
        data = b''.join(row[3] for row in sorted(rows))
        return dict(bytes=len(data), sha256=target.sha256(data))

    def counts(self, db, sql):
        table = re.search(r'FROM hku_data\.([a-z0-9_]+)', sql)[1]
        counts = {}
        for market, *_ in self.data[table]:
            counts[market] = counts.get(market, 0)+1
        return [dict(market=market, rows=count) for market, count in sorted(counts.items())]


class BuildTests(unittest.TestCase):
    def fixture(self, root):
        items = []
        (root / 'batches').mkdir()
        save(root / 'capture-plan.json', {})
        for period in (BY_NAME['DAY'], BY_NAME['1MIN']):
            batches, markets = [], {market: dict(rows=0, bytes=0, sha256=target.sha256(b''))
                                   for market in target.MARKETS}
            for identity in IDENTITIES:
                stamp = 202610200000 if period['name'] == 'DAY' else 202610201300
                data = record(period['name'], **identity, stamp=stamp)
                filename = 'batches/'+period['name'].lower()+'-'+identity['market']+'.rowbinary'
                (root / filename).write_bytes(data)
                digest = dict(rows=1, bytes=len(data), sha256=target.sha256(data))
                batches.append(dict(file=filename, market=identity['market'], identities=[identity], **digest))
                markets[identity['market']] = digest
            items.append(dict(name=period['name'], target_table=period['target_table'],
                              stage_table=target.STAGES[period['name']], batches=batches, market_rowbinary=markets))
        plan = dict(schema='schema', source_directory=str(root), identities=IDENTITIES,
                    completed_through='2026-10-20', metadata_candidates=[], metadata_held=[],
                    metadata_date_adjustments=[], periods=items)
        return plan, dict(plan_sha256='plan')

    def mocks(self, db):
        from contextlib import ExitStack
        stack = ExitStack()
        for name, value in (('schema_contract', lambda *_: 'schema'),
                            ('metadata_contract', lambda *_: None),
                            ('post_stage', db.post), ('rowbinary_query', db.rowbinary),
                            ('read_rows', db.counts)):
            stack.enter_context(mock.patch.object(target, name, side_effect=value))
        stack.enter_context(mock.patch.object(target.capture, 'durable_json', side_effect=save))
        stack.enter_context(redirect_stdout(io.StringIO()))
        return stack

    def test_build_and_exact_rerun_never_duplicate_or_touch_formal_tables(self):
        db = StageDatabase()
        with tempfile.TemporaryDirectory(dir=Path.cwd()) as directory:
            root = Path(directory)
            plan, receipt = self.fixture(root)
            with self.mocks(db):
                first = target.build(db, plan, receipt, root)
                count = len(db.writes)
                again = target.build(db, plan, receipt, root)
            self.assertEqual(first['inserted_batches'], 4)
            self.assertFalse(first['formal_kline_writes'])
            self.assertFalse(first['metadata_writes'])
            self.assertEqual(len(db.writes), count)
            self.assertFalse(again['database_writes_this_run'])
            self.assertEqual(again['reused_batches'], 4)

    def test_lost_insert_response_reconciles_exact_rows_without_resend(self):
        db = StageDatabase()
        db.fail_after_insert = True
        with tempfile.TemporaryDirectory(dir=Path.cwd()) as directory:
            root = Path(directory)
            plan, receipt = self.fixture(root)
            with self.mocks(db):
                with self.assertRaisesRegex(OSError, 'lost INSERT'):
                    target.build(db, plan, receipt, root)
                result = target.build(db, plan, receipt, root)
            self.assertEqual(result['reused_batches'], 1)
            inserts = [row for row in db.writes if row[2] is not None]
            self.assertEqual(len(inserts), 4)
            journal = target.capture.read_json(root / 'build-attempt.json')
            self.assertTrue(all(row['state'] == 'EXACT' for row in journal['batches'].values()))

    def test_lost_create_response_and_unowned_table_require_review(self):
        db = StageDatabase()
        db.fail_after_create = True
        with tempfile.TemporaryDirectory(dir=Path.cwd()) as directory:
            root = Path(directory)
            plan, receipt = self.fixture(root)
            with self.mocks(db):
                with self.assertRaisesRegex(OSError, 'lost CREATE'):
                    target.build(db, plan, receipt, root)
                count = len(db.writes)
                with self.assertRaisesRegex(ValueError, 'not proven'):
                    target.build(db, plan, receipt, root)
            self.assertEqual(len(db.writes), count)

    def test_unrelated_same_name_table_or_changed_uuid_is_never_adopted(self):
        db = StageDatabase()
        with tempfile.TemporaryDirectory(dir=Path.cwd()) as directory:
            root = Path(directory)
            plan, receipt = self.fixture(root)
            name = plan['periods'][0]['stage_table']
            db.meta[name] = dict(name=name, uuid='someone-else', engine='MergeTree')
            with self.mocks(db), self.assertRaisesRegex(ValueError, 'not proven'):
                target.build(db, plan, receipt, root)
            self.assertEqual(db.writes, [])
            db.meta.clear()
            with self.mocks(db):
                target.build(db, plan, receipt, root)
                count = len(db.writes)
                db.meta[name]['uuid'] = 'changed'
                with self.assertRaisesRegex(ValueError, 'not proven'):
                    target.build(db, plan, receipt, root)
            self.assertEqual(len(db.writes), count)

    def test_empty_uncertain_insert_and_conflicting_target_are_never_resent(self):
        self.assertFalse(target.may_send('EXACT', True))
        self.assertTrue(target.may_send('EMPTY', False))
        for state in ('EMPTY', 'CONFLICT'):
            with self.assertRaises(ValueError):
                target.may_send(state, True)

    def test_extra_stage_rows_are_detected_without_deletion(self):
        db = StageDatabase()
        with tempfile.TemporaryDirectory(dir=Path.cwd()) as directory:
            root = Path(directory)
            plan, receipt = self.fixture(root)
            with self.mocks(db):
                target.build(db, plan, receipt, root)
                table = plan['periods'][0]['stage_table']
                db.data[table].append(db.data[table][0])
                with self.assertRaisesRegex(ValueError, 'conflicts'):
                    target.build(db, plan, receipt, root)
            self.assertEqual(len(db.data[table]), 3)

    def test_http_writer_rejects_live_tables_wrong_templates_and_ambiguous_requests(self):
        db = StageDatabase()
        cases = [('day_k', dict(source_table='day_k')),
                 ('factor_day', dict(source_table='day_k')),
                 (target.STAGES['1MIN'], dict(source_table='day_k')),
                 (target.STAGES['DAY'], dict(source_table='day_k', path=Path('any'))),
                 (target.STAGES['DAY'], {})]
        with mock.patch.object(target.urllib.request, 'build_opener') as opener:
            for name, kwargs in cases:
                with self.assertRaises(ValueError):
                    target.post_stage(db, name, query_id='test', **kwargs)
            opener.assert_not_called()

    def test_http_errors_include_clickhouse_reason_and_no_credentials(self):
        db = StageDatabase()
        error = target.urllib.error.HTTPError('http://localhost', 500, 'failed', {},
                                              io.BytesIO(b'Code: 158. TOO_MANY_ROWS'))
        with mock.patch.object(target.urllib.request, 'build_opener') as factory:
            factory.return_value.open.side_effect = error
            with self.assertRaisesRegex(ValueError, 'Code: 158') as seen:
                target.post_stage(db, target.STAGES['DAY'], source_table='day_k', query_id='test')
            self.assertNotIn('pwd', str(seen.exception))

    def test_http_create_and_insert_preserve_synchronous_settings_and_query_id(self):
        db = StageDatabase()
        with tempfile.TemporaryDirectory(dir=Path.cwd()) as directory, \
                mock.patch.object(target.urllib.request, 'build_opener') as factory:
            factory.return_value.open.return_value.__enter__.return_value.read.return_value = b''
            name = target.STAGES['DAY']
            target.post_stage(db, name, source_table='day_k', query_id='durable-create')
            request = factory.return_value.open.call_args.args[0]
            self.assertEqual(request.data.decode(), 'CREATE TABLE hku_data.'+name+' AS hku_data.day_k')
            settings = target.urllib.parse.parse_qs(target.urllib.parse.urlsplit(request.full_url).query)
            self.assertEqual(settings['async_insert'], ['0'])
            self.assertEqual(settings['query_id'], ['durable-create'])
            path = Path(directory) / 'batch.rowbinary'
            data = record('DAY', stamp=202610200000)
            path.write_bytes(data)
            target.post_stage(db, name, path=path, query_id='durable-insert')
            request = factory.return_value.open.call_args.args[0]
            self.assertEqual(request.data, data)
            settings = target.urllib.parse.parse_qs(target.urllib.parse.urlsplit(request.full_url).query)
            self.assertEqual(settings['async_insert'], ['0'])
            self.assertEqual(settings['query_id'], ['durable-insert'])
            self.assertTrue(settings['query'][0].startswith('INSERT INTO hku_data.'+name+' '))


class PreflightIntegrationTests(unittest.TestCase):
    def test_real_source_receipts_to_immutable_batches_and_metadata_preview(self):
        with tempfile.TemporaryDirectory(dir=Path.cwd()) as directory:
            root, source, output = Path(directory), Path(directory) / 'source', Path(directory) / 'import'
            source.mkdir()
            pref = root / 'pref'
            pref.mkdir()
            official = {'markets': {'SH': [dict(code='510300', name='沪基金')],
                                    'SZ': [dict(code='159915', name='深基金')]}}
            save(pref / 'official-fund-directory.json', official)
            stocks = [dict(market='SH', code='510300', name='沪基金', type=5, valid=1,
                           startDate=20261015, endDate=99999999)]
            rules = [dict(market='SH', codepre='51', type=5), dict(market='SZ', codepre='159', type=5)]
            sources = {market: target.capture.discovery.normalize_records(
                'fund', market, official['markets'].get(market, []))[0] for market in target.MARKETS}
            identities = target.capture.discovery.classify_scope(stocks, rules, sources)
            identities = [dict(**row, classified_type=5) for row in identities]
            source_plan = dict(identities=identities, preflight_directory=str(pref),
                               completed_through='2026-10-20', target_start='2024-03-07')
            save(source / 'capture-plan.json', source_plan)
            source_hash = target.capture.sha256_file(source / 'capture-plan.json')
            report = dict(plan_sha256=source_hash, periods={})
            first_days = {'WEEK': '2026-10-16', 'MONTH': '2026-09-30',
                          'QUARTER': '2026-09-30', 'YEAR': '2025-12-31'}
            for period in PERIODS:
                day = dt.date.fromisoformat(first_days.get(period['name'], '2026-10-20'))
                bars = [dict(year=2024, month=3, day=6, hour=15, minute=0,
                             open=3.125, high=3.126, low=3.124, close=3.125, amount=1000, vol=200),
                        dict(year=day.year, month=day.month, day=day.day, hour=13, minute=0,
                             open=3.125, high=3.126, low=3.124, close=3.125, amount=1000, vol=200)]
                entries = []
                for identity in identities:
                    place = source / 'source' / period['name'] / (identity['market']+identity['code'])
                    place.mkdir(parents=True)
                    api = SimpleNamespace(get_security_bars=lambda *args: bars)
                    row = target.capture.capture_once(place, period, identity, DAY, api)
                    row['plan_sha256'] = source_hash
                    save(place / 'receipt.json', row)
                    entries.append(row)
                manifest = b''.join(target.capture.canonical(row) for row in entries)
                period_dir = source / 'source' / period['name']
                (period_dir / 'manifest.jsonl').write_bytes(manifest)
                save(period_dir / 'errors.json', [])
                summary = dict(status='CAPTURED', plan_sha256=source_hash, source_errors=0,
                               rejected_rows=0, retained_issue_rows=0,
                               manifest_sha256=target.sha256(manifest), rows=2, identities=2,
                               empty_identities=0)
                save(period_dir / 'summary.json', summary)
                report['periods'][period['name']] = summary
            save(source / 'report.json', report)
            schema = dict(tables=[], columns=[])
            for period in PERIODS:
                table = period['target_table']
                columns = target.COLUMNS if period['name'] != 'DAY' else [
                    ('market', 'FixedString(2)'), ('code', 'FixedString(6)'), *target.COLUMNS[2:]]
                schema['tables'].append(dict(name=table, engine='MergeTree', uuid='live-'+table,
                                              create_table_query='CREATE TABLE '+table+' ORDER BY (market, code, date)'))
                schema['columns'].extend(dict(table=table, name=name, type=kind) for name, kind in columns)
            def db_rows(sql):
                if sql == target.capture.STOCK_SQL:
                    return stocks
                if sql == target.capture.RULE_SQL:
                    return rules
                if 'timezone()' in sql:
                    return [dict(timezone='Asia/Shanghai')]
                if 'system.mutations' in sql:
                    return [dict(pending=0)]
                if 'system.disks' in sql:
                    return [dict(free_space=10**12)]
                if 'system.tables' in sql:
                    return []
                raise AssertionError(sql)
            db = SimpleNamespace(rows=db_rows)
            with mock.patch.object(target, 'checked_source', return_value=(source_plan, report)), \
                    mock.patch.object(target, 'schema_snapshot', return_value=schema), \
                    mock.patch.object(target, 'stock_schema', return_value={'uuid': 'stock'}), \
                    mock.patch.object(target, 'read_rows', return_value=[dict(rows=0)]), \
                    mock.patch.object(target, 'post_stage') as writer, \
                    mock.patch.object(target.capture, 'durable_json', side_effect=save), \
                    redirect_stdout(io.StringIO()):
                plan, receipt = target.preflight(db, source, output)
                self.assertEqual(len(plan['periods']), 10)
                self.assertEqual(len(plan['metadata_candidates']), 1)
                self.assertEqual(plan['metadata_candidates'][0]['startDate'], 20261020)
                self.assertFalse(receipt['production_writes'])
                second, reused = target.preflight(db, source, output)
                self.assertEqual(second, plan)
                self.assertEqual(reused, receipt)
                writer.assert_not_called()
                path = output / plan['periods'][0]['batches'][0]['file']
                path.write_bytes(b'tampered')
                with self.assertRaisesRegex(ValueError, 'batch changed'):
                    target.preflight(db, source, output)


if __name__ == '__main__':
    unittest.main()
