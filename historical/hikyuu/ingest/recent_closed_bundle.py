"""Verify packed finished-period evidence before any source or target comparison."""
import csv
from datetime import datetime
from decimal import Decimal
import hashlib
import io
import json
from pathlib import Path
import re
import stat
import zipfile

from historical.hikyuu.ingest.daily_packed_delivery import LIMIT
from historical.hikyuu.ingest.period_encoding_evidence import classify_losses
from historical.hikyuu.ingest.prepare_terminal_sample import convert
from historical.hikyuu.ingest.recent_closed_source import expected_closed_periods
from historical.hikyuu.ingest.recent_market_periods import LONG_TABLES


def load(path, expected_sha, plan, calendar):
    path = Path(path)
    if (not re.fullmatch(r'[0-9a-f]{64}', expected_sha) or path.is_symlink() or not path.is_file()
            or path.stat().st_size > LIMIT):
        raise ValueError('Invalid closed source archive')
    return decode(path.read_bytes(), expected_sha, plan, calendar)


def decode(payload, expected_sha, plan, calendar):
    if not isinstance(payload, bytes) or len(payload) > LIMIT or not re.fullmatch(r'[0-9a-f]{64}', expected_sha):
        raise ValueError('Invalid closed source archive')
    with zipfile.ZipFile(io.BytesIO(payload)) as archive:
        infos = archive.infolist()
        names = [item.filename for item in infos]
        if (not 2 <= len(names) <= 7 or len(names) != len(set(names)) or 'bundle.json' not in names
                or sum(item.file_size for item in infos) > LIMIT):
            raise ValueError('Invalid closed source archive inventory')
        for item in infos:
            if (not re.fullmatch(r'[a-zA-Z0-9_-]+\.(csv|json)', item.filename) or item.flag_bits & 1
                    or stat.S_ISLNK(item.external_attr >> 16)
                    or item.compress_type not in (zipfile.ZIP_STORED, zipfile.ZIP_DEFLATED)):
                raise ValueError('Unsafe closed source archive member')
        files = {name:archive.read(name) for name in names}
    if hashlib.sha256(files['bundle.json']).hexdigest() != expected_sha:
        raise ValueError('Closed bundle digest differs')
    meta = json.loads(files.pop('bundle.json'))
    if meta.get('schema') != 'terminal-recent-closed-bundle-v1' or not isinstance(meta.get('files'), dict):
        raise ValueError('Invalid closed source bundle')
    if set(meta['files']) != set(files) or 'manifest.json' not in files:
        raise ValueError('Closed bundle inventory differs')
    for name, raw in files.items():
        item = meta['files'][name]
        if len(raw) != item.get('bytes') or hashlib.sha256(raw).hexdigest() != item.get('sha256'):
            raise ValueError('Closed source file digest differs')
    report = json.loads(files.pop('manifest.json'))
    code = report.get('code')
    if (report.get('schema') != 'terminal-recent-closed-source-v1' or meta.get('code') != code
            or (report.get('start'), report.get('end')) != (plan['start'], plan['end'])
            or report.get('adjustment') != 'none' or report.get('fill_data') is not False
            or report.get('volume_policy') != 'SOURCE_UNCHANGED' or report.get('production_writes') is not False
            or report.get('cache_deleted') is not False or report.get('historical_asof_verified') is not False):
        raise ValueError('Invalid closed source manifest')
    captured = datetime.fromisoformat(report['captured_at'])
    expected = expected_closed_periods(plan, calendar, code, captured)
    items = report.get('periods')
    if not isinstance(items, list) or [item.get('table') for item in items] != list(LONG_TABLES):
        raise ValueError('Invalid closed period inventory')
    candidates, reviews, used = {}, [], set()
    for item in items:
        table, period = item['table'], item['period']
        targets = expected[period] if LONG_TABLES[table] == period else None
        if targets is None or item.get('targets') != targets:
            raise ValueError('Closed period targets differ')
        if not targets:
            if item.get('status') != 'NO_CLOSED_PERIOD_IN_SCOPE': raise ValueError('Unexpected closed source status')
            continue
        if item.get('status') != 'SOURCE_CAPTURED_NOT_ACCEPTED':
            reviews.extend(dict(table=table, end=t['end'], status='SOURCE_REQUIRES_REVIEW') for t in targets)
            continue
        name = period + '-raw.csv'
        if (report.get('download_status') != 'REQUEST_RETURNED' or item.get('file') != name
                or name not in files or hashlib.sha256(files[name]).hexdigest() != item.get('sha256')):
            raise ValueError('Closed period source differs')
        used.add(name)
        rows = list(csv.DictReader(io.StringIO(files[name].decode('utf-8-sig'))))
        labels = [row.get('source_index') for row in rows]
        wanted = {target['end'].replace('-', ''):target for target in targets}
        if (labels != sorted(set(labels)) or labels != item.get('labels') or not set(labels) <= set(wanted)
                or sorted(set(wanted) - set(labels)) != item.get('missing_labels')):
            raise ValueError('Closed period labels differ')
        for label in sorted(set(wanted) - set(labels)):
            reviews.append(dict(table=table, end=wanted[label]['end'], status='SOURCE_REQUIRES_REVIEW'))
        for row in rows:
            label = row['source_index']
            try:
                formatted = dict(row)
                timestamp = Decimal(str(formatted['time']))
                if not timestamp.is_finite() or timestamp != timestamp.to_integral_value():
                    raise ValueError('Terminal time is not exact integer milliseconds')
                formatted['time'] = str(int(timestamp))
                converted, loss = convert(formatted, code, '1d', label, preserve_ohlc_anomalies=True,
                                          snap_amount_float=True)
                nonzero = {key:value for key, value in loss.items() if Decimal(value) != 0}
                classification = classify_losses(row, nonzero)
                if any(value['classification'] == 'OTHER_PRECISION_LOSS' for value in classification.values()):
                    raise ValueError('Material source encoding loss')
                candidates[(table, wanted[label]['end'])] = dict(row=converted, target=wanted[label])
            except (ValueError, TypeError, KeyError, ArithmeticError) as exc:
                reviews.append(dict(table=table, end=wanted[label]['end'], status='SOURCE_REQUIRES_REVIEW',
                                    error_type=type(exc).__name__))
    if set(files) != used:
        raise ValueError('Unreferenced closed source file')
    return report, candidates, reviews
