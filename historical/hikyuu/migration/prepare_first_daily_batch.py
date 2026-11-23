"""Prepare cutoff-day equity batch and rollback evidence; SELECT-only access."""
import collections
import datetime as dt
from decimal import Decimal, ROUND_HALF_UP, localcontext
import hashlib
import json
from pathlib import Path
import re
import subprocess
import tempfile
import urllib.parse
import urllib.request
from zoneinfo import ZoneInfo

from probe_qmt_920680 import READER, ROOT

DAY = '2024-03-07'
EPOCH = int(dt.datetime(2024, 3, 7, tzinfo=ZoneInfo('Asia/Shanghai')).timestamp())


def convert(row, day=DAY, approved_reviews=frozenset()):
    day_value = dt.date.fromisoformat(day)
    if day_value < dt.date(2024, 3, 7): raise ValueError('Date precedes migration cutoff')
    epoch = int(dt.datetime.combine(day_value, dt.time(), ZoneInfo('Asia/Shanghai')).timestamp())
    code, market = row['symbol'].split('.')
    if not re.fullmatch(r'\d{6}', code) or market not in ('SH', 'SZ', 'BJ') or row['exchange'] != market:
        raise ValueError('Invalid security key')
    if (row['trade_date'] != day or row['bar_time'] != day + ' 00:00:00'
            or int(row['epoch_seconds']) != epoch or int(row['qmt_time_ms']) != epoch * 1000):
        raise ValueError('Daily date/timestamp mismatch')
    if row['quality_status'] != 'valid':
        from reviewed_source_quality import STATUS, row_identity
        if row['quality_status'] != STATUS or row_identity(row) not in approved_reviews:
            raise ValueError('Source quality status is not valid')
    values = {k: Decimal(str(row[k])) for k in ('open', 'high', 'low', 'close', 'amount', 'volume')}
    if any(not v.is_finite() or v < 0 for v in values.values()):
        raise ValueError('Invalid numeric value')
    if not (0 < values['low'] <= values['open'] <= values['high'] and values['low'] <= values['close'] <= values['high']):
        raise ValueError('Invalid OHLC')
    if values['volume'] != int(values['volume']):
        raise ValueError('Non-integer source volume')
    result = dict(market=market, code=code, date=epoch)
    rounded = 0
    with localcontext() as ctx:
        ctx.prec = 60
        for field in ('open', 'high', 'low', 'close'):
            scaled = values[field] * 1000
            result[field] = int(scaled.to_integral_value(rounding=ROUND_HALF_UP))
            rounded += scaled != result[field]
            if result[field] >= 2**32: raise ValueError('Price overflow')
        result['amount'] = int(values['amount'])
        result['volume'] = int(values['volume']) * 1000
        if max(result['amount'], result['volume']) >= 2**64: raise ValueError('Amount/volume overflow')
        loss = values['amount'] - result['amount']
    return result, rounded, loss


def assemble(source, stocks, target, day=DAY, approved_reviews=frozenset()):
    metadata = {}
    for stock in stocks:
        key = (stock['market'], stock['code'])
        if key in metadata: raise ValueError('Duplicate target stock metadata')
        metadata[key] = stock
    existing = {}
    for row in target:
        key = (row['market'], row['code'], int(row['date']))
        if key in existing: raise ValueError('Duplicate target daily keys')
        existing[key] = {k: int(v) if k not in ('market', 'code') else v for k, v in row.items()}
    seen, candidates, held, collisions = set(), [], [], []
    price_rounding, loss = 0, Decimal(0)
    for row in source:
        symbol = row['symbol']
        if symbol in seen: raise ValueError('Duplicate published source symbol: ' + symbol)
        seen.add(symbol)
        try:
            item, rounded, amount_loss = convert(row, day, approved_reviews)
            stock = metadata.get((item['market'], item['code']))
            if stock is None: raise ValueError('Missing target stock metadata')
            if int(stock['type']) not in (1, 8, 9, 11): raise ValueError('Outside equity batch scope')
            old = existing.get((item['market'], item['code'], item['date']))
            # Include any same-security row at an unexpected clock time as a
            # collision too: do not insert a second daily bar for that date.
            if any(k[:2] == (item['market'], item['code']) for k in existing):
                collisions.append(dict(symbol=symbol, identical_at_midnight=old == item))
            candidates.append(item)
            price_rounding += rounded
            loss += amount_loss
        except (ValueError, KeyError, ArithmeticError) as exc:
            held.append(dict(symbol=symbol, reason=str(exc), source=row))
    return candidates, held, collisions, dict(rounded_price_fields=price_rounding, amount_truncation_total=str(loss))


def main():
    subprocess.run(['sudo', '-n', 'true'], check=True)
    auth = json.loads(subprocess.check_output(['sudo', '-n', 'python3', '-c', READER], text=True))
    url = urllib.parse.urlsplit(auth['url'])
    if url.scheme not in ('http', 'https') or not url.hostname or url.username or url.password or url.query or url.fragment:
        raise ValueError('Unexpected database URL')
    settings = urllib.parse.urlencode(dict(readonly=1, max_threads=2, max_execution_time=60,
        max_memory_usage=536870912, max_rows_to_read=20000000, max_result_rows=20000, result_overflow_mode='throw'))
    opener = urllib.request.build_opener(urllib.request.ProxyHandler({}))

    def read(sql):
        if not sql.startswith('SELECT '): raise ValueError('SELECT only')
        request = urllib.request.Request(auth['url'].rstrip('/') + '/?' + settings,
            data=(sql + ' FORMAT JSON').encode(),
            headers={'X-ClickHouse-User': auth['usr'], 'X-ClickHouse-Key': auth['pwd']})
        with opener.open(request, timeout=70) as response: return json.load(response)

    out = Path(tempfile.mkdtemp(prefix='first_daily_batch_', dir=ROOT / 'artifacts/historical/hikyuu/migration_20240307'))
    files = []

    def save(name, rows):
        content = ''.join(json.dumps(r, ensure_ascii=False) + '\n' for r in rows).encode()
        (out / name).write_bytes(content)
        files.append(dict(file=name, rows=len(rows), sha256=hashlib.sha256(content).hexdigest()))

    print('Preparing QMT published/unadjusted daily batch:', DAY, flush=True)
    source_result = read("""SELECT symbol,exchange,trade_date,bar_time,
        toString(toUnixTimestamp(bar_time)) AS epoch_seconds,toString(qmt_time_ms) AS qmt_time_ms,
        toString(open) AS open,toString(high) AS high,toString(low) AS low,toString(close) AS close,
        toString(amount) AS amount,toString(volume) AS volume,quality_status,run_id,source_row_hash
        FROM qmt_history_dev.qmt_kline_1d_raw WHERE trade_date=toDate('2024-03-07') AND adjustment='none'
        AND run_id IN (SELECT run_id FROM qmt_history_dev.qmt_ingest_runs GROUP BY run_id
          HAVING argMax(state,tuple(state_version,recorded_at))='PUBLISHED') ORDER BY symbol,bar_time""")
    source = source_result['data']
    if not source: raise ValueError('No published source rows')
    stocks = read('SELECT * FROM hku_base.stock')['data']
    target = read(f'SELECT market,code,toUnixTimestamp(date) AS date,open,high,low,close,amount,volume FROM hku_data.day_k WHERE date >= toDateTime({EPOCH}) AND date < toDateTime({EPOCH+86400}) ORDER BY market,code,date')['data']
    schema = read("SELECT database,name,engine,create_table_query FROM system.tables WHERE (database='hku_data' AND name='day_k') OR (database='hku_base' AND name IN ('stock','version'))")['data']
    columns = read("SELECT name,type,position FROM system.columns WHERE database='hku_data' AND table='day_k' ORDER BY position")['data']
    wanted = [('market','FixedString(2)'),('code','FixedString(6)'),('date','DateTime'),
              ('open','UInt32'),('high','UInt32'),('low','UInt32'),('close','UInt32'),('amount','UInt64'),('volume','UInt64')]
    if [(r['name'],r['type']) for r in columns] != wanted:
        raise ValueError('Target columns changed; stop and review')
    candidates, held, collisions, rounding = assemble(source, stocks, target)
    for name, data in [('qmt-source.jsonl',source),('stock-snapshot.jsonl',stocks),
                       ('target-day-backup.jsonl',target),('schema-snapshot.jsonl',schema),
                       ('columns.jsonl',columns),('day_k-candidate.jsonl',candidates),
                       ('held-rows.jsonl',held),('target-collisions.jsonl',collisions)]: save(name,data)
    report = dict(status='PREPARED_NOT_IMPORTED' if candidates and not collisions else 'BLOCKED_FOR_TARGET_REVIEW',
        date=DAY, source_rows=len(source), candidate_rows=len(candidates), held_rows=len(held),
        held_reasons=dict(collections.Counter(r['reason'] for r in held)),
        by_market=dict(collections.Counter(r['market'] for r in candidates)), target_day_rows=len(target),
        target_collisions=len(collisions), rounding=rounding, files=files,
        source_statistics=source_result.get('statistics'), production_writes=False,
        next_gate='Recheck schema/source/target, isolated MergeTree rehearsal, then insert eligible rows with single-writer control and exact readback. Never blindly retry an uncertain insert.',
        rollback_scope='Candidate keys only; target-day backup is evidence, not permission to delete a partition.',
        limitations='First-day equities only; held rows excluded. Read-only snapshots are not transactional. No source immutability or full-history acceptance implied.',
        report_directory=str(out))
    (out / 'manifest.json').write_text(json.dumps(report, ensure_ascii=False, indent=2))
    print(json.dumps(report, ensure_ascii=False, indent=2))


if __name__ == '__main__':
    main()
