"""Scratch-only rehearsal of fill-missing publication; not a production writer.

The caller owns the isolated database and serializes all access. The journal
records an ambiguous send before issuing it; uncertain sends are never retried.
"""
import hashlib
import json
import os
from pathlib import Path
import re
import uuid

from historical.hikyuu.ingest.market_daily_schedule import PERIODS

FIELDS = ('market','code','date','open','high','low','close','amount','volume')
NUMERIC = FIELDS[2:]
TABLES = {name for name, _ in PERIODS}


def digest(data):
    return hashlib.sha256(json.dumps(data, sort_keys=True, separators=(',', ':'),
                                     ensure_ascii=True, allow_nan=False).encode()).hexdigest()


def _save(path, data):
    temp = path.parent/('.'+uuid.uuid4().hex+'.tmp')
    try:
        with temp.open('x', encoding='utf-8') as out:
            json.dump(data, out, sort_keys=True, ensure_ascii=True)
            out.flush()
            os.fsync(out.fileno())
        os.replace(temp, path)
        if os.name == 'posix':
            fd = os.open(path.parent, os.O_RDONLY)
            try: os.fsync(fd)
            finally: os.close(fd)
    finally:
        temp.unlink(missing_ok=True)


def _normalize(row, code):
    if not isinstance(row, dict) or set(row) != set(FIELDS):
        raise ValueError('Unexpected row fields')
    number, market = code.split('.')
    if row['market'] != market or row['code'] != number:
        raise ValueError('Row identity mismatch')
    row = dict(row)
    for field in NUMERIC:
        value = row[field]
        if isinstance(value, str) and value.isascii() and value.isdigit(): value = int(value)
        limit = 2**32 if field in ('date','open','high','low','close') else 2**64
        if type(value) is not int or not 0 <= value < limit:
            raise ValueError('Invalid encoded value: '+field)
        row[field] = value
    return row


def publish(db, table, code, candidates, directory, bundle_sha256):
    """Fill missing keys in isolated ClickHouse; reject conflicts and replays of uncertain sends."""
    if table not in TABLES or not re.fullmatch(r'[0-9]{6}\.(SH|SZ|BJ)', code):
        raise ValueError('Unexpected publication target')
    if not re.fullmatch(r'[0-9a-f]{64}', bundle_sha256):
        raise ValueError('Invalid source hash')
    if not isinstance(candidates, list) or not 0 < len(candidates) <= 1000:
        raise ValueError('Invalid source row count')
    source = [_normalize(row, code) for row in candidates]
    if [r['date'] for r in source] != sorted({r['date'] for r in source}):
        raise ValueError('Duplicate or unordered source keys')
    number, market = code.split('.')
    sql = ("SELECT market,code,toUnixTimestamp(date) AS date,open,high,low,close,amount,volume "
           "FROM hku_data."+table+" WHERE market='"+market+"' AND code='"+number
           +"' AND date>=toDateTime("+str(source[0]['date'])+") AND date<=toDateTime("+str(source[-1]['date'])+") "
           "ORDER BY date LIMIT 2001")
    def read():
        rows = [_normalize(row,code) for row in db.rows(sql)]
        if len(rows) > 2000 or len({r['date'] for r in rows}) != len(rows):
            raise ValueError('Duplicate or excessive target rows')
        return rows
    control = Path(directory)
    control.mkdir(parents=True, exist_ok=True)
    if control.is_symlink() or not control.is_dir():
        raise ValueError('Invalid journal directory')
    marker, receipt = control/'attempt.json', control/'completed.json'
    identity = dict(table=table, code=code, source_sha256=digest(source), bundle_sha256=bundle_sha256)
    if marker.exists():
        prior = json.loads(marker.read_text(encoding='utf-8'))
        if prior.get('identity') != identity or prior.get('status') != 'VERIFIED' or not receipt.is_file():
            raise ValueError('Existing send requires reconciliation; no retry')
        done = json.loads(receipt.read_text(encoding='utf-8'))
        if done.get('identity') != identity or done.get('after_sha256') != digest(read()):
            raise ValueError('Verified publication no longer matches')
        return dict(done, replay=True, inserted_this_run=0)
    before = read()
    indexed = {row['date']:row for row in before}
    if any(row['date'] in indexed and indexed[row['date']] != row for row in source):
        raise ValueError('Existing key conflicts; no write')
    missing = [row for row in source if row['date'] not in indexed]
    if read() != before:
        raise ValueError('Target changed before send')
    _save(marker, dict(status='INSERT_PENDING_OR_ATTEMPTED', identity=identity,
                       before_sha256=digest(before), missing_rows=len(missing)))
    if missing:
        db.query('INSERT INTO hku_data.'+table+' ('+','.join(FIELDS)+') FORMAT JSONEachRow\n'
                 +'\n'.join(json.dumps(row,allow_nan=False) for row in missing))
    after = read()
    expected = sorted(before+missing, key=lambda row:row['date'])
    if after != expected:
        raise ValueError('Post-write reconciliation differs; no retry')
    done = dict(status='SCRATCH_PUBLICATION_VERIFIED', identity=identity, source_rows=len(source),
                inserted_rows=len(missing), identical_rows=len(source)-len(missing),
                after_sha256=digest(after), production_writes=False)
    _save(receipt, done)
    _save(marker, dict(status='VERIFIED', identity=identity))
    return dict(done, replay=False, inserted_this_run=len(missing))
