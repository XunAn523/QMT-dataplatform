"""Exact-key evidence for the reviewed 2026-10-24 minute-only append."""
import datetime as dt
import hashlib
import json
import re
import struct
from pathlib import Path

from hikyuu_daily_incremental import FIELDS, encode_rowbinary, sha256_file
from test_qmt_isolated import BASE

ROOT = BASE/'tdx_minute_gap_import_20261024'
SOURCE = BASE/'tdx_all_period_gaps_20261024/full_depth_v1'
SOURCE_SHA = '005da714d62f6238babe8ba79e171835f65c5adb6947717cf7a3416f6fab5c14'
DETAILS_SHA = '8f299e9fb0fac1412ff5a01ee76b7e17690ae4e5fed6cd7dd9276906df3f1dca'
TABLES = {'1MIN':'min_k','5MIN':'min5_k','15MIN':'min15_k','30MIN':'min30_k','60MIN':'min60_k'}
COUNTS = {'1MIN':37223,'5MIN':153515,'15MIN':46336,'30MIN':23168,'60MIN':11584}
SUCCESS = 'HIKYUU_MINUTE_GAPS_APPENDED_AND_EXACTLY_VERIFIED'


def read(path):
    return json.loads(Path(path).read_text(encoding='utf-8'))


def decode(path, identity):
    result = {}
    for row in struct.iter_unpack('<B2sB6sIIIIIQQ', Path(path).read_bytes()):
        if (row[0]!=2 or row[2]!=6 or row[1].decode()!=identity['market']
                or row[3].decode()!=identity['code'] or row[4] in result):
            raise ValueError('Minute candidate identity or duplicate differs')
        result[row[4]] = tuple(row[4:])
    if list(result)!=sorted(result):
        raise ValueError('Minute candidate timestamps are unordered')
    return result


def payload_path(batch):
    expected = batch['period']+'/'+batch['market']+batch['code']+'/missing.rowbinary'
    if (batch['period'] not in TABLES or batch['market'] not in ('BJ','SH','SZ')
            or not re.fullmatch(r'\d{6}',batch['code']) or batch['file']!=expected):
        raise ValueError('Unexpected minute candidate path')
    path = SOURCE/expected
    if sha256_file(path)!=batch['sha256'] or path.stat().st_size!=batch['rows']*46:
        raise ValueError('Minute candidate bytes changed')
    return path


def fingerprint(batch, rows):
    digest = hashlib.sha256()
    for row in sorted(tuple(int(v) for v in row) for row in rows):
        if len(row)!=7:
            raise ValueError('Unexpected protected payload width')
        digest.update(encode_rowbinary(dict(zip(FIELDS,(batch['market'],batch['code'],*row))),batch['period']))
    return dict(rows=len(rows),sha256=digest.hexdigest())


def live_rows(db, batch, through):
    # No lower bound: protect older history as well as the source comparison window.
    payload_path(batch)
    end = (dt.date.fromisoformat(through)+dt.timedelta(days=1)).isoformat()
    query = ('SELECT groupArray(tuple(toUInt32(date),open,high,low,close,amount,volume)) AS payloads '
        'FROM hku_data.'+TABLES[batch['period']]+" PREWHERE market='"+batch['market']
        +"' AND code='"+batch['code']+"' WHERE date<toDateTime('"+end+" 00:00:00','Asia/Shanghai')")
    rows = db.rows(query,max_rows_to_read=50000000)
    if len(rows)!=1:
        raise ValueError('Unexpected minute readback shape')
    return [tuple(int(v) for v in row) for row in rows[0]['payloads']]


def reconcile(db,batch,through):
    candidates = decode(payload_path(batch),batch)
    original,seen = [],set()
    for row in live_rows(db,batch,through):
        if row[0] in candidates:
            if row!=candidates[row[0]] or row[0] in seen:
                raise ValueError('Minute gap target conflicts or duplicates')
            seen.add(row[0])
        else:
            original.append(row)
    if fingerprint(batch,original)!=batch['protected']:
        raise ValueError('Protected existing minute values changed')
    if len(seen) not in (0,len(candidates)):
        raise ValueError('Partial minute gap INSERT; never resend')
    return 'EXACT' if len(seen)==len(candidates) else 'EMPTY'


def load_release():
    if not (ROOT/'publish.json').exists():
        return None
    receipt,plan = read(ROOT/'publish.json'),read(ROOT/'plan.json')
    if (receipt.get('status')!=SUCCESS or receipt.get('plan_sha256')!=sha256_file(ROOT/'plan.json')
            or plan.get('source_plan_sha256')!=SOURCE_SHA or plan.get('details_sha256')!=DETAILS_SHA
            or plan.get('counts')!=COUNTS or receipt.get('counts')!=COUNTS
            or receipt.get('existing_values_preserved') is not True
            or receipt.get('market_watermark_unchanged') is not True
            or receipt.get('schema_uuids_unchanged') is not True or receipt.get('client_sample_rows',0)<=0):
        raise ValueError('Minute gap acceptance evidence differs')
    if sha256_file(SOURCE/'plan.json')!=SOURCE_SHA or sha256_file(SOURCE/'details.json')!=DETAILS_SHA:
        raise ValueError('Minute source evidence changed')
    totals = dict.fromkeys(TABLES,0)
    keys = set()
    for batch in plan['batches']:
        payload_path(batch)
        key = batch['period'],batch['market'],batch['code']
        if key in keys or batch['kind'] not in ('EQUITY','INDEX','FUND'):
            raise ValueError('Duplicate or invalid minute release batch')
        keys.add(key)
        totals[batch['period']] += batch['rows']
    if totals!=COUNTS:
        raise ValueError('Minute release total differs')
    return dict(plan=plan,receipt=receipt)


def count(name,kind=None,market=None,before=None):
    release = load_release()
    if not release or name not in TABLES:
        return 0
    total = 0
    for batch in release['plan']['batches']:
        if batch['period']==name and (kind is None or batch['kind']==kind) and (market is None or batch['market']==market):
            total += batch['rows'] if before is None else sum(epoch<before for epoch in decode(payload_path(batch),batch))
    return total


def added_dates(name):
    import numpy as np
    release = load_release()
    if not release or name not in TABLES:
        return {}
    return {(b['market'].encode(),b['code'].encode()):np.array(list(decode(payload_path(b),b)),dtype='<u4')
            for b in release['plan']['batches'] if b['period']==name}


def verify_targets(db):
    release = load_release()
    if not release:
        return None
    plan = release['plan']
    from hikyuu_daily_incremental import schema_snapshot
    if schema_snapshot(db,plan['periods'])!=plan['schema']:
        raise ValueError('Minute gap schema/UUID changed')
    for batch in plan['batches']:
        if reconcile(db,batch,plan['through'])!='EXACT':
            raise ValueError('Accepted minute additions are missing')
    return dict(status=SUCCESS,rows=sum(COUNTS.values()),counts=COUNTS)


def assert_resolved(own=False):
    if own or not (ROOT/'attempt.json').exists():
        return
    journal = read(ROOT/'attempt.json')
    if journal.get('status')!='COMPLETE' or load_release() is None:
        raise ValueError('Minute gap append is unresolved; reconcile before daily writes')
