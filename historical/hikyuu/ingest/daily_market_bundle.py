"""Content-addressed, per-security source evidence for future daily publication.

This module captures and validates evidence only. It never authorizes database
writes, decides whether a date is a trading day, or deletes terminal cache.
"""
import csv
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal
import hashlib
import io
import json
from pathlib import Path
import re

from historical.hikyuu.ingest.collect_daily_market_candidate import INTRADAY, LONG
from historical.hikyuu.ingest.collect_terminal_sample import FIELDS
from historical.hikyuu.ingest.daily_suspension import SHORT_PERIODS, valid_empty_source, valid_tick
from historical.hikyuu.ingest.market_daily_schedule import PERIODS as TABLE_PERIODS
from historical.hikyuu.ingest.period_encoding_evidence import classify_losses
from historical.hikyuu.ingest.prepare_terminal_sample import convert
from historical.hikyuu.ingest.terminal_long_period_evidence import natural_period_end

PERIODS = (*INTRADAY, '1d', *LONG)
PERIOD_TABLE = {aliases[0]:table for table, aliases in TABLE_PERIODS}
MAX_BYTES = 20*1024*1024


def sha(raw):
    return hashlib.sha256(raw).hexdigest()


def _manifest(report, raw):
    if (not isinstance(report, dict) or report.get('schema') != 'terminal-daily-market-candidate-v1'
            or report.get('status') != 'SOURCE_CAPTURED_NOT_ACCEPTED'
            or report.get('adjustment') != 'none' or report.get('fill_data') is not False
            or report.get('volume_policy') != 'SOURCE_UNCHANGED'
            or report.get('database_written') is not False or report.get('cache_deleted') is not False):
        raise ValueError('Invalid daily candidate contract')
    code, day = report.get('code'), report.get('trade_day')
    attempt=report.get('source_attempt')
    if attempt is not None and (not isinstance(attempt,str) or not re.fullmatch(r'[0-9a-f]{32}',attempt)):
        raise ValueError('Invalid recovery source attempt')
    if not isinstance(code,str) or not re.fullmatch(r'[0-9]{6}\.(SH|SZ|BJ)',code):
        raise ValueError('Invalid daily candidate symbol')
    if not isinstance(day,str) or not re.fullmatch(r'\d{4}-\d{2}-\d{2}',day):
        raise ValueError('Invalid daily candidate date')
    parsed_day = date.fromisoformat(day)
    captured = datetime.fromisoformat(report['captured_at'])
    if captured.tzinfo is None or captured.utcoffset() is None:
        raise ValueError('Capture time must include timezone')
    local = captured.astimezone(timezone(timedelta(hours=8)))
    if local.date() < parsed_day or (local.date() == parsed_day and (local.hour,local.minute) < (15,0)):
        raise ValueError('Candidate captured before close')
    periods = report.get('periods')
    if not isinstance(periods,list) or [p.get('period') for p in periods] != list(PERIODS):
        raise ValueError('Unexpected period inventory')
    statuses = {'SOURCE_CAPTURED_NOT_ACCEPTED','RETROSPECTIVE_ASOF_UNAVAILABLE', 'NO_FRAME_UNRESOLVED',
                'MISSING_FIELDS_REVIEW','EXPECTED_LABEL_NOT_RETURNED','DUPLICATE_LABEL_REVIEW',
                'SOURCE_INDEX_REVIEW','QUERY_ERROR_REVIEW'}
    expected = set()
    for item in periods:
        period, status = item['period'], item.get('status')
        if status not in statuses: raise ValueError('Unexpected source status')
        name = item.get('file')
        if status == 'SOURCE_CAPTURED_NOT_ACCEPTED' and name != period+'-raw.csv':
            raise ValueError('Missing captured source file')
        if period in LONG and local.date() != parsed_day and status == 'SOURCE_CAPTURED_NOT_ACCEPTED':
            raise ValueError('Later capture cannot establish historical long period')
        if name is not None:
            if name not in (period+'-raw.csv',period+'-full-response.csv') or name in expected:
                raise ValueError('Unexpected source file')
            if name not in raw or not isinstance(raw[name],bytes) or sha(raw[name]) != item.get('sha256'):
                raise ValueError('Source file digest mismatch')
            expected.add(name)
    if set(raw) != expected or sum(map(len,raw.values())) > MAX_BYTES:
        raise ValueError('Source file inventory differs')
    evidence = report.get('suspension_evidence')
    if evidence is not None and (not valid_tick(evidence, code, day)
            or evidence.get('captured_at') != report.get('captured_at')
            or not valid_empty_source(report.get('downloads'), periods)):
        raise ValueError('Invalid suspension evidence')
    if evidence is not None:
        for item in periods:
            if item['period'] not in SHORT_PERIODS:
                continue
            if item.get('file') != item['period'] + '-full-response.csv':
                raise ValueError('Invalid suspension source file')
            reader = csv.DictReader(io.StringIO(raw[item['file']].decode('utf-8-sig')))
            if not set(('source_index', *FIELDS)).issubset(reader.fieldnames or ()) or next(reader, None) is not None:
                raise ValueError('Suspension source is not empty')
    return code, parsed_day


def bundle_files(report, raw):
    code, day = _manifest(report,raw)
    files = dict(raw)
    files['candidate-manifest.json'] = json.dumps(report,sort_keys=True,ensure_ascii=True,indent=2,
                                                  allow_nan=False).encode()
    meta = dict(schema='terminal-daily-market-bundle-v1',code=code,trade_day=day.isoformat(),
                adjustment='none',volume_policy='SOURCE_UNCHANGED',database_written=False,cache_deleted=False,
                files={name:dict(bytes=len(data),sha256=sha(data)) for name,data in sorted(files.items())})
    files['bundle.json'] = json.dumps(meta,sort_keys=True,ensure_ascii=True,indent=2).encode()
    return files


def load_bundle(directory, expected_sha):
    if not isinstance(expected_sha,str) or not re.fullmatch(r'[0-9a-f]{64}',expected_sha):
        raise ValueError('Invalid bundle hash')
    folder = Path(directory)
    if folder.is_symlink() or not folder.is_dir(): raise ValueError('Invalid bundle directory')
    def read(name):
        if '/' in name or '\\' in name or Path(name).name != name: raise ValueError('Invalid file name')
        path = folder/name
        if path.is_symlink() or not path.is_file() or path.stat().st_size > MAX_BYTES:
            raise ValueError('Invalid source file')
        return path.read_bytes()
    encoded = read('bundle.json')
    if sha(encoded) != expected_sha: raise ValueError('Bundle hash mismatch')
    bundle = json.loads(encoded)
    if (bundle.get('schema') != 'terminal-daily-market-bundle-v1' or bundle.get('adjustment') != 'none'
            or bundle.get('volume_policy') != 'SOURCE_UNCHANGED' or bundle.get('database_written') is not False
            or bundle.get('cache_deleted') is not False):
        raise ValueError('Invalid bundle contract')
    inventory = bundle.get('files')
    if not isinstance(inventory,dict) or 'candidate-manifest.json' not in inventory or len(inventory) > 13:
        raise ValueError('Invalid bundle inventory')
    files, size = {}, 0
    for name, meta in inventory.items():
        data = read(name)
        size += len(data)
        if size > MAX_BYTES or len(data) != meta.get('bytes') or sha(data) != meta.get('sha256'):
            raise ValueError('Bundle file mismatch')
        files[name] = data
    report = json.loads(files.pop('candidate-manifest.json'))
    code, day = _manifest(report,files)
    if (bundle.get('code'),bundle.get('trade_day')) != (code,day.isoformat()):
        raise ValueError('Bundle identity mismatch')
    return report, files


def encode_candidates(report, raw):
    """Encode each captured period independently; retain all failures as review."""
    code, day = _manifest(report,raw)
    compact = day.strftime('%Y%m%d')
    candidates, summary = {}, {}
    for item in report['periods']:
        period, table = item['period'], PERIOD_TABLE[item['period']]
        if item['status'] != 'SOURCE_CAPTURED_NOT_ACCEPTED':
            summary[table] = dict(status='SOURCE_REVIEW_REQUIRED',source_status=item['status'])
            continue
        try:
            rows = list(csv.DictReader(io.StringIO(raw[item['file']].decode('utf-8-sig'))))
            if not rows or len(rows) > 1000 or len(rows) != item['rows']:
                raise ValueError('Unexpected source row count')
            expected_label = natural_period_end(period,day).strftime('%Y%m%d') if period in LONG else compact
            converted, losses, ohlc_anomalies = [], [], []
            for row in rows:
                label = str(row.get('source_index',''))
                if (label != expected_label if period in LONG or period == '1d' else label[:8] != expected_label):
                    raise ValueError('Source label outside target period')
                formatted = dict(row)
                timestamp = Decimal(str(formatted['time']))
                if not timestamp.is_finite() or timestamp != timestamp.to_integral_value():
                    raise ValueError('Terminal time is not exact integer milliseconds')
                formatted['time'] = str(int(timestamp))
                values={key:Decimal(str(row[key])) for key in ('open','high','low','close')}
                if (all(value.is_finite() and value>0 for value in values.values())
                        and not (values['low']<=values['open']<=values['high']
                                 and values['low']<=values['close']<=values['high'])):
                    ohlc_anomalies.append(dict(source_index=label,**{key:str(row[key]) for key in values}))
                encoded, loss = convert(formatted,code,'1m' if period in INTRADAY else '1d',label[:8],
                                        preserve_ohlc_anomalies=True,snap_amount_float=True)
                loss = {k:v for k,v in loss.items() if Decimal(v) != 0}
                converted.append(encoded)
                if loss:
                    losses.append(dict(source_index=label,fields=loss,classification=classify_losses(row,loss)))
            if period in LONG and len(rows) != 1: raise ValueError('Duplicate long-period row')
            if [r['date'] for r in converted] != sorted({r['date'] for r in converted}):
                raise ValueError('Duplicate or unordered source dates')
            candidates[table] = converted
            material = sum(any(f['classification'] == 'OTHER_PRECISION_LOSS' for f in x['classification'].values())
                           for x in losses)
            summary[table] = dict(status='ENCODED_NOT_APPROVED',source_rows=len(rows),encoding_loss_rows=len(losses),
                                  other_loss_rows=material,losses=losses[:3],
                                  source_ohlc_anomaly_rows=len(ohlc_anomalies),
                                  source_ohlc_anomaly_examples=ohlc_anomalies[:3])
        except (ValueError,KeyError,IndexError,TypeError,ArithmeticError) as exc:
            summary[table] = dict(status='SOURCE_REVIEW_REQUIRED',error_type=type(exc).__name__,error=str(exc)[:180])
    return candidates, summary
