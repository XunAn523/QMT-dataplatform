"""Compare terminal, raw TDX and stored same-day index values, read-only."""
from datetime import datetime
from decimal import Decimal, InvalidOperation
import json
from pathlib import Path
import sys
import tempfile

from historical.hikyuu.ingest.compare_market_asset_overlap import DELIVERY, SAMPLES, target_rows
from historical.hikyuu.ingest.verify_terminal_isolated import load_bundle

ROOT = Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT / 'historical/hikyuu/migration'))
from hikyuu_daily_incremental import auth_and_db, durable_json
from probe_index_kline_feasibility import HOST, PORT, MARKETS


def ratio(numerator, denominator):
    try:
        a, b = Decimal(str(numerator)), Decimal(str(denominator))
        if not a.is_finite() or not b.is_finite() or a < 0 or b <= 0:
            return None
        return round(float(a / b), 6)
    except (InvalidOperation, TypeError, ValueError):
        return None


def capture(api, market, code, days):
    wanted, matched, pages = set(days), {}, []
    for offset in range(0, 4000, 800):
        bars = api.get_index_bars(9, MARKETS[market], code, offset, 800)
        if bars is None or not isinstance(bars, list):
            raise ValueError('TDX request returned no valid page')
        if not bars:
            break
        dates = []
        for bar in bars:
            date = datetime(int(bar['year']), int(bar['month']), int(bar['day'])).strftime('%Y%m%d')
            dates.append(date)
            if date in wanted:
                if date in matched:
                    raise ValueError('TDX returned duplicate target dates')
                matched[date] = bar
        if len(set(dates)) != len(dates):
            raise ValueError('TDX page contains duplicate dates')
        pages.append(dict(offset=offset, rows=len(bars), earliest=min(dates), latest=max(dates)))
        if wanted <= matched.keys() or min(dates) <= min(wanted):
            break
    return matched, pages


def main():
    from pytdx.hq import TdxHq_API
    items = [(code, day, digest) for code, day, digest in SAMPLES if code != '510300.SH']
    prepared = []
    for code, day, digest in items:
        folder = DELIVERY / ('sample_' + digest[:24])
        bundle, data = load_bundle(folder, digest)
        if (bundle['code'], bundle['day'], len(data['day_k'])) != (code, day, 1):
            raise ValueError('Terminal sample identity mismatch')
        prepared.append((code, day, digest, data['day_k'][0]))
    _, db = auth_and_db()
    if db.rows('SELECT timezone() AS timezone')[0]['timezone'] != 'Asia/Shanghai':
        raise ValueError('Unexpected database timezone')
    root = ROOT / 'artifacts/historical/hikyuu/terminal_acceptance/tdx_index_units'
    root.mkdir(parents=True, exist_ok=True)
    out = Path(tempfile.mkdtemp(prefix='compare_', dir=root))
    report = dict(status='TDX_INDEX_COMPARISON_STARTED', production_writes=False, samples=[],
        endpoint=dict(host=HOST, port=PORT),
        limitations=['Ratios are evidence of differences, not proof of economic unit or source correctness',
                     'No automatic scaling, database write or cache deletion'])
    durable_json(out / 'report.json', report)
    api = TdxHq_API()
    if not api.connect(HOST, PORT, time_out=10):
        raise ConnectionError('TDX endpoint unavailable')
    try:
        for code in dict.fromkeys(x[0] for x in prepared):
            symbol, market = code.split('.')
            days = [x[1] for x in prepared if x[0] == code]
            print(json.dumps(dict(event='TDX_INDEX_CHECKING', code=code)), flush=True)
            try:
                bars, pages = capture(api, market, symbol, days)
            except Exception as exc:
                bars, pages = {}, []
                error = type(exc).__name__ + ': ' + str(exc)
            else:
                error = None
            for _, day, digest, source in (x for x in prepared if x[0] == code):
                target = target_rows(db, 'day_k', code, day)
                if len(target) != 1:
                    raise ValueError('Missing or duplicate target day: ' + code + ' ' + day)
                tdx = bars.get(day)
                terminal_volume = Decimal(source['volume']) / 1000
                stored_volume = Decimal(target[0]['volume']) / 1000
                raw_volume = tdx.get('vol') if tdx else None
                item = dict(code=code, day=day, bundle_sha256=digest, terminal_volume=str(terminal_volume),
                    tdx_volume=str(raw_volume) if raw_volume is not None else None,
                    stored_volume=str(stored_volume), terminal_to_tdx=ratio(terminal_volume, raw_volume),
                    stored_to_tdx=ratio(stored_volume, raw_volume), pages=pages, tdx_error=error,
                    raw_tdx=tdx, target_encoded=target[0])
                report['samples'].append(item)
                durable_json(out / 'report.json', report)
                print(json.dumps(dict(event='TDX_INDEX_RESULT', code=code, day=day,
                    terminal_volume=item['terminal_volume'], tdx_volume=item['tdx_volume'],
                    stored_volume=item['stored_volume'], terminal_to_tdx=item['terminal_to_tdx'],
                    stored_to_tdx=item['stored_to_tdx'], tdx_error=error), ensure_ascii=False), flush=True)
    finally:
        api.disconnect()
    count = sum(item['tdx_volume'] is not None for item in report['samples'])
    report['status'] = 'TDX_INDEX_COMPARISON_NO_WRITES' if count == len(items) else 'TDX_INDEX_COMPARISON_INCOMPLETE_NO_WRITES'
    durable_json(out / 'report.json', report)
    print(json.dumps(dict(status=report['status'], samples=len(report['samples']), tdx_rows=count,
                          production_writes=False, report=str(out / 'report.json'))), flush=True)


if __name__ == '__main__':
    main()
