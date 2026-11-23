"""Fund discovery must not invent identities, certify empty BJ or write data."""
from contextlib import redirect_stdout
import datetime as dt
import io
import json
from pathlib import Path
import struct
import tempfile
from types import SimpleNamespace
import unittest
from unittest import mock

import hikyuu_fund_tdx_preflight as target


def stock(market='SH', code='510300', kind=5, **changes):
    return dict(market=market, code=code, name='fund', type=kind, valid=1,
                startDate=20261015, endDate=99999999, **changes)


def scope_inputs():
    stocks = [stock(), stock('SZ', '159915')]
    rules = [dict(market='SH', codepre='51', type=5),
             dict(market='SZ', codepre='159', type=5)]
    sources = {market: {} for market in target.MARKET_NAMES}
    for row in stocks:
        sources[row['market']][(row['market'], row['code'])] = row['name']
    return stocks, rules, sources


def bar(year, month, day, **changes):
    return dict(year=year, month=month, day=day, hour=15, minute=0,
                open=2.123, high=2.124, low=2.12, close=2.123,
                vol=100, amount=21230, **changes)


class API:
    def __init__(self):
        self.disconnect = mock.Mock()

    def connect(self, *_a, **_kw):
        return True

    def get_security_count(self, market):
        return 0 if market == 2 else 1

    def get_security_list(self, market, offset):
        return [dict(code='510300' if market == 1 else '159915',
                     name='fund', volunit=100, decimal_point=3)]

    def get_security_bars(self, category, market, code, offset, count):
        data = [bar(1991, 1, 2), bar(2024, 3, 7), bar(2026, 10, 16)]
        end = len(data) - offset
        return data[max(0, end-count):end] if end > 0 else []


def save(path, value):
    path.write_text(json.dumps(value, ensure_ascii=False), encoding='utf-8')


class FundPreflightTests(unittest.TestCase):
    def test_real_truncated_gbk_record_keeps_code_units_and_original_bytes(self):
        # SH page 0, record 559, captured from the pinned endpoint on 2026-10-21.
        record = bytes.fromhex('383830363534640043686174475054b8af65020002aeefc54400000000')
        with self.assertRaises(UnicodeDecodeError):
            record[8:16].decode('gbk')
        result = target.decode_catalog_page(struct.pack('<H', 1) + record)[0]
        self.assertEqual(result['code'], '880654')
        self.assertEqual(result['name'], 'ChatGPT')
        self.assertEqual(result['name_raw_hex'], '43686174475054b8')
        self.assertEqual(result['name_pending_hex'], 'b8')
        self.assertEqual(result['wire_record_hex'], record.hex())
        self.assertEqual((result['volunit'], result['decimal_point']), (100, 2))

    def test_directory_parser_does_not_hide_internal_corruption_or_short_packets(self):
        record = struct.pack('<6sH8s4sBI4s', b'510300', 100,
                             b'\xff' + b'fund123', b'\0'*4, 3, 0, b'\0'*4)
        with self.assertRaises(UnicodeDecodeError):
            target.decode_catalog_page(struct.pack('<H', 1) + record)
        with self.assertRaises(ValueError):
            target.decode_catalog_page(struct.pack('<H', 2) + record)

    def test_complete_gbk_directory_name_is_not_changed(self):
        name = '华夏基金'.encode('gbk')
        record = struct.pack('<6sH8s4sBI4s', b'510300', 100, name,
                             b'\0'*4, 3, 123456, b'\0'*4)
        result = target.decode_catalog_page(struct.pack('<H', 1) + record)[0]
        self.assertEqual(result['name'], '华夏基金')
        self.assertEqual(result['name_pending_hex'], '')
        self.assertEqual(result['pre_close_wire_uint32'], 123456)

    def test_transport_adapter_retains_original_reply_and_logs_only_the_name_tail(self):
        record = bytes.fromhex('383830363534640043686174475054b8af65020002aeefc54400000000')
        payload = struct.pack('<H', 1) + record
        class WireParser:
            def __init__(self, client, lock):
                self.client = client
            def setParams(self, market, offset):
                self.params = market, offset
            def call_api(self):
                return self.parseResponse(self.client)
        with tempfile.TemporaryDirectory(dir=Path.cwd()) as directory, \
                mock.patch.dict('sys.modules', {
                    'pytdx': SimpleNamespace(), 'pytdx.parser': SimpleNamespace(),
                    'pytdx.parser.get_security_list': SimpleNamespace(GetSecurityList=WireParser)}):
            adapter = target.FundDirectoryAPI(SimpleNamespace(client=payload, lock=None), Path(directory))
            rows = adapter.get_security_list(1, 0)
            self.assertEqual(rows[0]['code'], '880654')
            self.assertEqual((Path(directory) / 'directory-pages/1-0.bin').read_bytes(), payload)
            self.assertEqual(adapter.events[0]['status'], 'NAME_SUFFIX_TRUNCATED')
            self.assertEqual(adapter.events[0]['name_pending_hex'], 'b8')

    def test_directory_offset_advances_by_returned_rows(self):
        class PartialPages:
            def get_security_count(self, market):
                return 5
            def get_security_list(self, market, offset):
                return [dict(code=str(i).zfill(6)) for i in range(offset, min(offset+2, 5))]
        api = PartialPages()
        api.get_security_list = mock.Mock(wraps=api.get_security_list)
        result = target._market_catalog(api, 1, {(1, str(i).zfill(6)) for i in range(5)})
        self.assertEqual(len(result), 5)
        self.assertEqual(api.get_security_list.call_args_list,
                         [mock.call(1, 0), mock.call(1, 2), mock.call(1, 4)])

    def test_directory_failure_includes_wire_market_and_offset(self):
        api = API()
        api.get_security_list = lambda *a: None
        with self.assertRaisesRegex(ConnectionError, 'market=1 offset=0'):
            target._market_catalog(api, 1, set())

    def test_directory_worker_logs_are_separate_and_bj_unknown_is_not_fatal(self):
        with tempfile.TemporaryDirectory(dir=Path.cwd()) as directory:
            output = Path(directory)
            def worker(args, **options):
                options['stdout'].write('SDK startup noise\n')
                save(Path(args[-1]), dict(markets={
                    'SH': [dict(code='510300', name='fund')],
                    'SZ': [dict(code='159915', name='fund')], 'BJ': None}, errors={}))
                return SimpleNamespace(returncode=0)
            with mock.patch.object(target.subprocess, 'run', side_effect=worker):
                sources, errors = target.collect_directory(output)
            self.assertEqual(len(sources['SH']), 1)
            self.assertEqual(sources['BJ'], {})
            self.assertIn('BJ', errors)
            self.assertEqual((output / 'official-directory.log').read_text(), 'SDK startup noise\n')

    def test_unknown_and_mistyped_funds_are_held_without_guessing_types(self):
        stocks, rules, sources = scope_inputs()
        sources['SH'][('SH', '530999')] = 'new fund'
        stocks[1]['type'] = 1
        result = target.classify_scope(stocks, rules, sources)
        states = {row['code']: row['state'] for row in result}
        self.assertEqual(states, dict(
            **{'510300': 'MATCHED', '530999': 'MISSING_TARGET',
               '159915': 'WRONG_TARGET_TYPE'}))
        self.assertIsNone(next(row for row in result if row['code'] == '530999')['target_type'])

    def test_beijing_candidates_are_not_discarded_and_startdate_is_not_a_filter(self):
        stocks, rules, sources = scope_inputs()
        stocks.append(stock('BJ', '900001'))
        rules.append(dict(market='BJ', codepre='900', type=5))
        sources['BJ'][('BJ', '900001')] = 'fund'
        result = target.classify_scope(stocks, rules, sources)
        samples = target.choose_samples(result, {
            (target.MARKETS[row['market']], row['code']): {} for row in result})
        self.assertEqual({row['market'] for row in samples}, {'SH', 'SZ', 'BJ'})
        self.assertTrue(all(row['target_start_date'] == 20261015 for row in samples))
        with self.assertRaisesRegex(ValueError, 'Unsafe'):
            target.classify_scope([], [], {'SH': {('SH', "bad'code"): 'fund'},
                                           'SZ': {}, 'BJ': {}})

    def test_duplicate_directory_keys_stop_before_discovery(self):
        stocks, rules, sources = scope_inputs()
        with self.assertRaisesRegex(ValueError, 'Duplicate'):
            target.classify_scope(stocks + [stocks[0]], rules, sources)

    def test_only_matched_funds_present_in_tdx_are_selected(self):
        stocks, rules, sources = scope_inputs()
        scope = target.classify_scope(stocks, rules, sources)
        scope.append(dict(market='SH', code='530999', target_type=5,
                          state='MISSING_TARGET'))
        samples = target.choose_samples(scope, {(1, '510300'): {}})
        self.assertEqual([row['code'] for row in samples], ['510300'])

    def test_wire_catalog_is_queried_once_per_wire_market(self):
        stocks, rules, sources = scope_inputs()
        scope = target.classify_scope(stocks, rules, sources)
        api = API()
        api.get_security_count = mock.Mock(wraps=api.get_security_count)
        found, statuses = target.tdx_catalog(api, scope)
        self.assertEqual(set(found), {(1, '510300'), (0, '159915')})
        self.assertEqual(api.get_security_count.call_args_list,
                         [mock.call(1), mock.call(1), mock.call(0), mock.call(0), mock.call(2)])
        self.assertIn('NOT_PROOF_OF_ABSENCE', statuses['BJ'])

    def test_a_name_change_does_not_prevent_read_only_identity_probing(self):
        stocks, rules, sources = scope_inputs()
        stocks[0]['name'] = 'old name'
        scope = target.classify_scope(stocks, rules, sources)
        samples = target.choose_samples(scope, {(1, '510300'): {}})
        self.assertEqual(samples[0]['state'], 'NAME_CHANGE_REVIEW')
        self.assertEqual(stocks[0]['name'], 'old name')

    def test_partial_or_changed_wire_directory_is_not_certified(self):
        for page in (None, [], [dict(code='510300'), dict(code='510300')]):
            api = API()
            api.get_security_list = lambda *a: page
            with self.subTest(page=page), self.assertRaises((ValueError, ConnectionError)):
                target.tdx_catalog(api, [])
        api = API()
        api.get_security_count = mock.Mock(side_effect=[1, 2])
        with self.assertRaisesRegex(ValueError, 'changed'):
            target.tdx_catalog(api, [])

    def test_none_response_needs_a_live_sentinel(self):
        api = SimpleNamespace(get_security_bars=lambda *a: None,
                              get_index_bars=lambda *a: None)
        checked = target.CheckedFundAPI(api)
        with self.assertRaises(ConnectionError):
            checked.get_security_bars(8, 1, '510300', 0, 800)
        api.get_index_bars = lambda *a: [bar(2026, 10, 16)]
        self.assertEqual(checked.get_security_bars(8, 1, '510300', 800, 1), [])
        self.assertEqual(checked.none_responses, 1)

    def test_bj_directory_unavailable_is_reported_without_sz_fallback(self):
        api = API()
        counts = mock.Mock(side_effect=lambda market: (
            (_ for _ in ()).throw(ConnectionError('unsupported')) if market == 2 else 1))
        api.get_security_count = counts
        _, statuses = target.tdx_catalog(api, [])
        self.assertIn('NOT_PROOF_OF_ABSENCE', statuses['BJ'])
        self.assertEqual(counts.call_args_list[-1], mock.call(2))

    def test_daily_projection_does_not_require_intraday_fields(self):
        class DailyAPI(API):
            def get_security_bars(self, *args):
                return [{k: v for k, v in row.items() if k not in ('hour', 'minute')}
                        for row in super().get_security_bars(*args)]
        stocks, rules, sources = scope_inputs()
        sample = target.classify_scope(stocks, rules, sources)[0]
        period = next(p for p in target.enabled_periods(target.load_registry()) if p['name'] == 'DAY')
        result = target.sample_probes(DailyAPI(), [sample], [period], dt.date(2026, 10, 20))[0]
        self.assertEqual(result['status'], 'EXACT_BOUNDARY')
        self.assertEqual(result['encoding_samples'][0]['native_stamp'], 202610160000)

    def test_all_native_periods_probe_raw_depth_and_keep_source_samples(self):
        stocks, rules, sources = scope_inputs()
        scope = target.classify_scope(stocks, rules, sources)
        periods = target.enabled_periods(target.load_registry())
        results = target.sample_probes(API(), scope[:1], periods, dt.date(2026, 10, 20))
        self.assertEqual(len(results), 10)
        self.assertEqual({row['status'] for row in results}, {'EXACT_BOUNDARY'})
        day = next(row for row in results if row['period'] == 'DAY')
        self.assertEqual(day['first'], '1991-01-02')
        evidence = day['encoding_samples']
        self.assertEqual([row['native_stamp'] for row in evidence],
                         [202610160000, 202403070000])
        self.assertEqual(evidence[0]['raw']['close'], 2.123)
        self.assertEqual(day['encoding_status'], 'SAMPLE_ONLY_UNIT_REVIEW_REQUIRED')

    def test_full_read_only_preflight_keeps_bj_empty_as_unresolved(self):
        stocks, rules, sources = scope_inputs()
        periods = target.enabled_periods(target.load_registry())
        db = SimpleNamespace(rows=lambda sql, **kw: rules if 'coderuletype' in sql else stocks)
        api = API()
        source_api = API()
        api.get_security_bars = mock.Mock(side_effect=AssertionError('poisoned directory connection'))
        source_api.get_security_bars = mock.Mock(wraps=source_api.get_security_bars)
        factory = mock.Mock(side_effect=[api, source_api])

        def collect(output):
            save(output / 'official-fund-directory.json', {'test': True})
            return sources, {}

        with tempfile.TemporaryDirectory(dir=Path.cwd()) as directory:
            output = Path(directory)
            with mock.patch.multiple(
                    target, load_auth=lambda: {}, MinuteDB=lambda auth: db,
                    completed_through=lambda db: (dt.date(2026, 10, 20),
                                                  {m: 20261020 for m in target.MARKET_NAMES}),
                    official_module_hash=lambda: 'fixture', collect_directory=collect,
                    FundDirectoryAPI=lambda api, output: SimpleNamespace(
                        events=[], get_security_count=api.get_security_count,
                        get_security_list=api.get_security_list),
                    durable_json=save, target_inventory=lambda db, periods: {
                        p['name']: [dict(market=m, rows=0, first=None, last=None)
                                    for m in target.MARKET_NAMES] for p in periods}), \
                    mock.patch.dict('sys.modules', {
                        'pytdx': SimpleNamespace(),
                        'pytdx.hq': SimpleNamespace(TdxHq_API=factory)}):
                report = target.run(output)
            self.assertFalse(report['production_writes'])
            self.assertIn('NOT_PROOF_OF_ABSENCE', report['beijing']['status'])
            self.assertFalse(report['metadata_changed_during_probe'])
            self.assertEqual(report['source_errors'], 0)
            self.assertEqual(len(report['by_period']), 10)
            self.assertTrue((output / 'scope.json').is_file())
            self.assertTrue((output / 'sample-details.json').is_file())
            api.disconnect.assert_called_once()
            source_api.disconnect.assert_called_once()
            api.get_security_bars.assert_not_called()
            self.assertTrue(source_api.get_security_bars.called)
            self.assertEqual(factory.call_count, 2)

    def test_failure_prints_one_compact_report_and_has_no_write_side_effect(self):
        with tempfile.TemporaryDirectory(dir=Path.cwd()) as directory, \
                mock.patch.object(target, 'CONTROL', Path(directory)), \
                mock.patch.object(target, 'durable_json', side_effect=save), \
                mock.patch.object(target, 'run', side_effect=ValueError('injected failure')):
            stream = io.StringIO()
            with redirect_stdout(stream):
                self.assertEqual(target.main(), 1)
            report = json.loads(stream.getvalue())
            self.assertFalse(report['production_writes'])
            self.assertEqual(report['error_type'], 'ValueError')
            self.assertEqual(len(stream.getvalue().splitlines()), 1)


if __name__ == '__main__':
    unittest.main()
