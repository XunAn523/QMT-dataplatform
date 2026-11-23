"""Capture bounded native evidence for held symbols; read-only quality lookup."""
import argparse
import json
from pathlib import Path
import tempfile

from audit_official_weight_source import FIELDS, DEFAULT_TDX_HOST
from classify_weight_changes import keyed
from hikyuu_daily_incremental import CONTROL, durable_json
import weight_review_ledger as ledger


def target(db, market, code):
    ledger.quality_for(ledger.empty(), market + '.' + code)  # Validate SQL identity.
    rows = db.rows("SELECT " + ','.join(FIELDS) + " FROM hku_base.stkweight WHERE market='"
                   + market + "' AND code='" + code + "' ORDER BY date")
    keyed(rows, market)
    return rows


def capture(db, api, root):
    value = ledger.load()
    identities = sorted(v['symbol'] for v in value['holds'].values())
    if not identities or len(identities) > 30 or len({tuple(k) for k in identities}) != len(identities):
        raise ValueError('Expected 1..30 unique held symbols for bounded review')
    root.mkdir(parents=True, exist_ok=True)
    output = Path(tempfile.mkdtemp(prefix='capture_', dir=root))
    durable_json(output / 'ledger-before.json', value)
    report = dict(status='REVIEW_CAPTURE_STARTED', production_writes=False,
                  ledger_sha256=ledger.digest(value), captured_at=ledger.now(),
                  tdx_host=DEFAULT_TDX_HOST, tdx_port=7709, symbols=[], report_directory=str(output))
    durable_json(output / 'report.json', report)
    try:
        for market, code in identities:
            symbol = market + '.' + code
            before = target(db, market, code)
            source_market = {'SH': 1, 'SZ': 0, 'BJ': 0}[market]
            first = api.get_xdxr_info(source_market, code)
            second = api.get_xdxr_info(source_market, code)
            if not isinstance(first, list) or not isinstance(second, list):
                raise ValueError('Native weight response missing for ' + symbol)
            # Keep raw replies even when unequal or empty; neither approves deletion.
            after = target(db, market, code)
            packet = dict(symbol=symbol, hold=value['holds'][symbol],
                          target=before, native_first=first, native_second=second,
                          native_stable=first == second, native_nonempty=bool(first),
                          target_stable=before == after,
                          quality=ledger.quality_for(value, symbol))
            durable_json(output / (symbol + '.json'), packet)
            packet_hash = ledger.digest(packet)
            report['symbols'].append(dict(symbol=symbol, target_rows=len(before), native_rows=len(first),
                native_stable=packet['native_stable'], native_nonempty=bool(first),
                target_stable=packet['target_stable'], packet_sha256=packet_hash))
            if before != after:
                raise ValueError('Target changed during capture: ' + symbol)
            durable_json(output / 'report.json', report)
        if ledger.digest(ledger.load()) != report['ledger_sha256']:
            raise ValueError('Ledger changed during capture')
        report['status'] = 'HELD_WEIGHT_EVIDENCE_CAPTURED_NOT_APPROVED'
        report['all_native_stable_nonempty'] = all(r['native_stable'] and r['native_nonempty'] for r in report['symbols'])
    except Exception as exc:
        report.update(status='REVIEW_CAPTURE_STOPPED_NO_DB_WRITES', error_type=type(exc).__name__)
        raise
    finally:
        durable_json(output / 'report.json', report)
    return report


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    group = parser.add_mutually_exclusive_group(required=True)
    group.add_argument('--collect-held', action='store_true')
    group.add_argument('--symbol', help='market.code, e.g. SH.688316')
    args = parser.parse_args()
    if args.symbol:
        print(json.dumps(ledger.quality_for(ledger.load(), args.symbol), ensure_ascii=False))
        return
    from pytdx.hq import TdxHq_API
    from hikyuu_clickhouse_auth import load_auth
    from import_first_minute_day import MinuteDB
    from run_hikyuu_daily_incremental import daily_run_lock
    from sync_hikyuu_daily_reference_updates import writer_lock
    api = TdxHq_API()
    with daily_run_lock(), writer_lock():
        try:
            if not api.connect(DEFAULT_TDX_HOST, 7709, time_out=5):
                raise ValueError('TDX connection unavailable')
            result = capture(MinuteDB(load_auth()), api, CONTROL / 'weight-review' / 'evidence')
        finally:
            api.disconnect()
    print(json.dumps(dict(status=result['status'], production_writes=False, symbols=len(result['symbols']),
                          all_native_stable_nonempty=result['all_native_stable_nonempty'],
                          report_directory=result['report_directory']), ensure_ascii=False))
    for summary in result['symbols']:
        packet = json.loads((Path(result['report_directory']) / (summary['symbol'] + '.json')).read_text())
        dates = {e['key'][2] for e in packet['hold']['latest_events']}
        dates.update(r['date'] for e in packet['hold']['latest_events'] for r in e.get('replacements', []))
        raw = [r for r in packet['native_first'] if r['year'] * 10000 + r['month'] * 100 + r['day'] in dates]
        print(json.dumps(dict(symbol=summary['symbol'], stable=summary['native_stable'],
                              target_dates=[r['date'] for r in packet['target'] if r['date'] in dates],
                              native_events=[{k: r.get(k) for k in ('year', 'month', 'day', 'category',
                                  'qianzongguben', 'houzongguben')} for r in raw[:3]],
                              native_matched_rows=len(raw)), ensure_ascii=False))


if __name__ == '__main__':
    main()
