"""Read terminal instrument metadata for a confirmed universe, without downloading bars."""
import argparse
from collections import Counter
from datetime import datetime, timezone
import json
from pathlib import Path
import re
import tempfile

from historical.hikyuu.ingest.collect_terminal_sample import validate_request, verify_connection


def validate_symbols(symbols):
    if (not symbols or len(symbols) != len(set(symbols))
            or any(not re.fullmatch(r'[0-9]{6}\.(SH|SZ|BJ)', s) for s in symbols)):
        raise ValueError('Expected unique six-digit SH/SZ/BJ symbols')
    return sorted(symbols)


def observation(code, detail):
    if not isinstance(detail, dict) or not detail:
        return dict(code=code, status='NO_INSTRUMENT_DETAIL')
    fields = ('InstrumentID', 'ExchangeID', 'InstrumentName', 'OpenDate', 'CreateDate', 'ExpireDate')
    result = dict(code=code, status='OBSERVED', **{name: str(detail.get(name, '')) for name in fields})
    try:
        value = result['OpenDate']
        date = datetime.strptime(value, '%Y%m%d')
        if date.strftime('%Y%m%d') != value or not 19900101 <= int(value) <= 20991231:
            raise ValueError('unreasonable date')
        result['open_date_valid'] = True
    except ValueError:
        result['open_date_valid'] = False
    result['identity_matches'] = result['InstrumentID'] == code.split('.')[0]
    return result


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--expected-host', required=True)
    parser.add_argument('--terminal', type=Path, required=True)
    parser.add_argument('--symbol', action='append', required=True)
    args = parser.parse_args()
    symbols = validate_symbols(args.symbol)
    for code in symbols:
        validate_request(args.expected_host, code, '20240306')
    root = args.terminal.resolve(strict=True)
    repo = Path(__file__).resolve().parents[3]
    base = repo / 'artifacts/historical/hikyuu/terminal_holdings_metadata'
    base.mkdir(parents=True, exist_ok=True)
    out = Path(tempfile.mkdtemp(prefix='inventory_', dir=base))
    api = None
    try:
        from xtquant import xtdata
        api = xtdata
        connection = verify_connection(api, root)
        rows = [observation(code, api.get_instrument_detail(code)) for code in symbols]
        report = dict(status='TERMINAL_INSTRUMENT_METADATA_CAPTURED_NO_DOWNLOAD',
            production_writes=False, market_data_downloaded=False, connection=connection,
            observed_utc=datetime.now(timezone.utc).isoformat(), symbols=rows,
            limitations=['OpenDate is source metadata, not proof of trading or historical code continuity',
                         'Empty downloaded windows require separate review'])
        (out / 'report.json').write_text(json.dumps(report, ensure_ascii=False, indent=2), encoding='utf-8')
        summary = Counter(r['status'] for r in rows)
        print(json.dumps(dict(status=report['status'], symbol_count=len(rows), categories=dict(summary),
            invalid_dates=[r['code'] for r in rows if not r.get('open_date_valid')],
            identity_mismatch=[r['code'] for r in rows if r.get('status') == 'OBSERVED' and not r.get('identity_matches')],
            after_boundary=[r['code'] for r in rows if r.get('open_date_valid') and r['OpenDate'] > '20240306'],
            report=str(out / 'report.json')), ensure_ascii=False), flush=True)
    finally:
        if api is not None:
            api.disconnect()


if __name__ == '__main__':
    main()
