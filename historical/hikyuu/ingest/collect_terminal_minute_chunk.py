"""Collect a bounded symbol/time window; preserve raw and encoded 1m evidence."""
import argparse
import csv
from datetime import datetime, timezone
import hashlib
import io
import json
from pathlib import Path
import tempfile

from historical.hikyuu.ingest.collect_terminal_sample import FIELDS, validate_request, verify_connection
from historical.hikyuu.ingest.terminal_minute_chunk import convert_chunk


def process(api, code, first, last, output, *, market_quarter=False, effective_start=None, holdings_recent=False):
    # Validate the complete request before making any download call.
    convert_chunk(code, first, last, [], market_quarter=market_quarter, holdings_recent=holdings_recent)
    if effective_start is not None:
        if not market_quarter or not first <= effective_start <= last:
            raise ValueError('Invalid quarter effective start')
        if datetime.strptime(effective_start, '%Y%m%d').strftime('%Y%m%d') != effective_start:
            raise ValueError('Invalid quarter effective start')
    requested_start = effective_start or first
    api.download_history_data(code, '1m', requested_start + '000000', last + '235959', incrementally=False)
    frame = api.get_local_data(FIELDS, [code], period='1m', start_time=requested_start+'000000',
        end_time=last+'235959', count=-1, dividend_type='none', fill_data=False).get(code)
    if frame is None:
        raise ValueError('Missing source response; do not infer empty history')
    if not set(FIELDS).issubset(frame.columns):
        raise ValueError('Missing source fields')
    raw_csv = frame.to_csv(index=True, index_label='source_index').encode('utf-8')
    rows = list(csv.DictReader(io.StringIO(raw_csv.decode('utf-8-sig'))))
    if any(str(row.get('source_index', ''))[:8] < requested_start for row in rows):
        raise ValueError('Source returned a bar before the requested exchange boundary')
    candidate, stats = convert_chunk(code, first, last, rows, market_quarter=market_quarter, holdings_recent=holdings_recent)
    (output / '1m-raw.csv').write_bytes(raw_csv)
    (output / 'min_k-candidate.jsonl').write_bytes(candidate)
    report = dict(status='CHUNK_CAPTURED_NOT_UPLOADED' if rows else 'EMPTY_SOURCE_NOT_ACCEPTED',
        code=code, period='1m', start=first, end=last, adjustment='none', fill_data=False,
        raw_sha256=hashlib.sha256(raw_csv).hexdigest(), candidate=stats,
        source_rows=len(rows), database_written=False, cache_deleted=False,
        source_empty_not_proof_of_suspension=not bool(rows))
    if market_quarter:
        report['chunk_policy'] = 'MARKET_QUARTER_92_V1'
        report['effective_start'] = requested_start
    if holdings_recent:
        report['chunk_policy'] = 'HOLDINGS_RECENT_20261103_V1'
    return report


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--expected-host', required=True)
    parser.add_argument('--terminal', type=Path, required=True)
    parser.add_argument('--code', required=True)
    parser.add_argument('--start', required=True)
    parser.add_argument('--end', required=True)
    args = parser.parse_args()
    validate_request(args.expected_host, args.code, args.start)
    validate_request(args.expected_host, args.code, args.end)
    convert_chunk(args.code, args.start, args.end, [])
    root = args.terminal.resolve(strict=True)
    repo = Path(__file__).resolve().parents[3]
    base = repo / 'artifacts/historical/hikyuu/terminal_minute_chunks'
    base.mkdir(parents=True, exist_ok=True)
    out = Path(tempfile.mkdtemp(prefix=args.code + '_' + args.start + '_' + args.end + '_', dir=base))
    report = dict(status='CAPTURE_STARTED', database_written=False, cache_deleted=False)
    api = None
    try:
        from xtquant import xtdata
        api = xtdata
        connection = verify_connection(api, root)
        report = process(api, args.code, args.start, args.end, out)
        report['connection'] = connection
    except Exception as exc:
        report.update(status='FAILED_PARTIAL_PRESERVED', error_type=type(exc).__name__)
        raise
    finally:
        if api is not None:
            api.disconnect()
        report['finished_utc'] = datetime.now(timezone.utc).isoformat()
        (out / 'manifest.json').write_text(json.dumps(report, ensure_ascii=False, indent=2), encoding='utf-8')
        print(json.dumps(dict(status=report['status'], code=args.code, start=args.start, end=args.end,
            rows=report.get('source_rows'), database_written=False, cache_deleted=False,
            report=str(out / 'manifest.json')), ensure_ascii=False), flush=True)


if __name__ == '__main__':
    main()
