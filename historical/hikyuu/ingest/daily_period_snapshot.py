"""Immutable raw long-period observation; not an as-of or import approval."""
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal, InvalidOperation
import hashlib
import json
import os
from pathlib import Path
import re
import uuid

from historical.hikyuu.ingest.terminal_long_period_evidence import classify_label

PERIODS = ('1w', '1mon', '1q', '1hy', '1y')
FIELDS = ('time', 'open', 'high', 'low', 'close', 'volume', 'amount')
SHANGHAI = timezone(timedelta(hours=8))


def build_snapshot(code, as_of, captured_at, entries):
    if not isinstance(code, str) or not re.fullmatch(r'[0-9]{6}\.(SH|SZ|BJ)', code):
        raise ValueError('Invalid symbol')
    if not isinstance(as_of, str) or not re.fullmatch(r'\d{4}-\d{2}-\d{2}', as_of):
        raise ValueError('Invalid as-of date')
    day = date.fromisoformat(as_of)
    if not isinstance(captured_at, str):
        raise ValueError('Capture time must include timezone')
    captured = datetime.fromisoformat(captured_at)
    if captured.tzinfo is None or captured.utcoffset() is None:
        raise ValueError('Capture time must include timezone')
    if not isinstance(entries, list) or [e.get('period') for e in entries] != list(PERIODS):
        raise ValueError('Expected exactly five ordered long periods')
    stored = []
    for item in entries:
        status = item.get('status')
        if status not in ('DATA', 'EMPTY_UNRESOLVED', 'SOURCE_ERROR'):
            raise ValueError('Unknown source status')
        if status != 'DATA':
            if item.get('row') is not None:
                raise ValueError('Non-data source entry cannot contain a row')
            stored.append(dict(period=item['period'], status=status))
            continue
        row = item.get('row')
        if not isinstance(row, dict) or set(row) != set(FIELDS) | {'source_index'}:
            raise ValueError('Unexpected raw source fields')
        if any(not isinstance(row[k], str) for k in row):
            raise ValueError('Raw source fields must remain strings')
        for field in FIELDS:
            try:
                value = Decimal(row[field])
            except InvalidOperation as exc:
                raise ValueError('Invalid raw numeric field') from exc
            if not value.is_finite():
                raise ValueError('Non-finite raw numeric field')
        label = classify_label(item['period'], row['source_index'], day)
        stored.append(dict(period=item['period'], status='DATA', row=dict(row),
                           label_classification=label['classification']))
    local_day = captured.astimezone(SHANGHAI).date()
    if local_day == day:
        timing = 'SAME_LOCAL_DATE_SOURCE_COMPLETENESS_UNVERIFIED'
    elif local_day > day:
        timing = 'CAPTURED_AFTER_ASOF_NOT_A_PROVEN_HISTORICAL_SNAPSHOT'
    else:
        timing = 'CAPTURED_BEFORE_ASOF_REVIEW'
    return dict(schema='terminal-daily-period-source-snapshot-v1', status='CAPTURED_NOT_ACCEPTED',
                code=code, as_of=as_of, captured_at=captured_at, timing=timing,
                adjustment='none', volume_policy='SOURCE_UNCHANGED', periods=stored,
                historical_asof_verified=False, production_writes=False)


def snapshot_bytes(snapshot):
    return json.dumps(snapshot, sort_keys=True, ensure_ascii=True, separators=(',', ':'),
                      allow_nan=False).encode('utf-8')


def persist_snapshot(directory, snapshot):
    """Publish by hash without overwriting an earlier source observation."""
    rebuilt = build_snapshot(snapshot['code'], snapshot['as_of'], snapshot['captured_at'],
                             [dict(period=e['period'], status=e['status'], **({'row':e['row']} if 'row' in e else {}))
                              for e in snapshot['periods']])
    if snapshot != rebuilt:
        raise ValueError('Snapshot contract changed')
    directory = Path(directory)
    directory.mkdir(parents=True, exist_ok=True)
    if directory.is_symlink() or not directory.is_dir():
        raise ValueError('Unexpected snapshot directory')
    data = snapshot_bytes(snapshot)
    checksum = hashlib.sha256(data).hexdigest()
    target = directory/(checksum+'.json')
    temp = directory/('.'+uuid.uuid4().hex+'.partial')
    try:
        with temp.open('xb') as output:
            output.write(data)
            output.flush()
            os.fsync(output.fileno())
        try:
            os.link(temp, target)
        except FileExistsError:
            if target.is_symlink() or not target.is_file() or target.read_bytes() != data:
                raise ValueError('Existing snapshot differs')
        if target.is_symlink() or target.read_bytes() != data:
            raise ValueError('Published snapshot differs')
        if os.name == 'posix':
            fd = os.open(directory, os.O_RDONLY)
            try:
                os.fsync(fd)
            finally:
                os.close(fd)
    finally:
        temp.unlink(missing_ok=True)
    return dict(sha256=checksum, path=str(target), status='SNAPSHOT_PRESERVED_NOT_ACCEPTED')
