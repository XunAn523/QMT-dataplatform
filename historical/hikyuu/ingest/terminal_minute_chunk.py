"""Convert one symbol's bounded 1m raw rows without inventing missing bars."""
from datetime import datetime
from decimal import Decimal
import hashlib
import json
import re

from historical.hikyuu.ingest.prepare_terminal_sample import convert


def convert_chunk(code, first, last, raw_rows, *, market_quarter=False, holdings_recent=False):
    if not re.fullmatch(r'[0-9]{6}\.(SH|SZ|BJ)', code):
        raise ValueError('Invalid security code')
    if any(not re.fullmatch(r'[0-9]{8}', value) for value in (first, last)):
        raise ValueError('Invalid date format')
    start = datetime.strptime(first, '%Y%m%d').date()
    end = datetime.strptime(last, '%Y%m%d').date()
    if start > end:
        raise ValueError('Inverted date range')
    if type(market_quarter) is not bool or type(holdings_recent) is not bool or (market_quarter and holdings_recent):
        raise ValueError('Invalid chunk policy')
    if holdings_recent:
        from historical.hikyuu.ingest.recent_holdings_contract import SYMBOLS, FIRST, LAST
        if code not in SYMBOLS or (first, last) != (FIRST, LAST):
            raise ValueError('Recent holdings request outside pinned scope')
    elif market_quarter:
        from historical.hikyuu.ingest.market_minute_contract import expected_quarters, expected_older_quarters
        if {'start': first, 'end': last} not in expected_quarters() + expected_older_quarters():
            raise ValueError('Quarter chunk must match a frozen market quarter')
    elif (end - start).days > 30:
        raise ValueError('Chunk must not exceed 31 calendar days')
    if not holdings_recent and (start.year < 2020 or end.strftime('%Y%m%d') > '20240306'):
        raise ValueError('Outside current backfill range')
    output, loss_count, seen = [], 0, set()
    for raw in raw_rows:
        stamp = str(raw['source_index'])
        if len(stamp) != 14:
            raise ValueError('Unexpected minute index')
        day = datetime.strptime(stamp[:8], '%Y%m%d').date()
        if not start <= day <= end:
            raise ValueError('Minute outside requested range')
        candidate, losses = convert(raw, code, '1m', stamp[:8])
        key = (candidate['market'], candidate['code'], candidate['date'])
        if key in seen:
            raise ValueError('Duplicate source minute key')
        seen.add(key)
        output.append(candidate)
        loss_count += any(Decimal(v) != 0 for v in losses.values())
    output.sort(key=lambda r: r['date'])
    payload = ''.join(json.dumps(r, sort_keys=True, separators=(',', ':'), allow_nan=False) + '\n'
                      for r in output).encode('utf-8')
    return payload, dict(rows=len(output), unique_keys=len(seen), encoding_loss_rows=loss_count,
        first_epoch=output[0]['date'] if output else None,
        last_epoch=output[-1]['date'] if output else None,
        sha256=hashlib.sha256(payload).hexdigest())
