"""Acceptance and exact audit exclusions for the 2026-10-22 native extension.

Only newly accepted keys are excluded from older baseline hashes. Existing
payloads are never exempted by date ranges, numeric tolerances or identities.
"""
from functools import lru_cache
import hashlib
import json
import struct
from pathlib import Path
import urllib.parse
import urllib.request

from hikyuu_daily_incremental import FIELDS, encode_rowbinary, rowbinary_query, schema_snapshot, sha256_file
from test_qmt_isolated import BASE

ROOT = BASE/'tdx_extended_import_20261022'
PLAN_DIRECTORY = BASE/'tdx_extended_additions_20261022/run_t9ilbsup'
PLAN_SHA256 = '7bd6689ed5de988d2fd2eba45af999247e617bbf0d73aa6b1df2c4d586995d61'
TABLES = dict(DAY='day_k', WEEK='week_k', MONTH='month_k', QUARTER='quarter_k', YEAR='year_k')
SUCCESS = 'HIKYUU_TDX_EXTENDED_HISTORY_PUBLISHED_AND_FULLY_VERIFIED'


def read(path):
    return json.loads(Path(path).read_text(encoding='utf-8'))


def load_release():
    path = ROOT/'publish.json'
    if not path.exists():
        return None
    receipt = read(path)
    plan = read(ROOT/'publication-plan.json')
    if (receipt.get('status') != SUCCESS or receipt.get('source_plan_sha256') != PLAN_SHA256
            or sha256_file(ROOT/'publication-plan.json') != receipt.get('publication_plan_sha256')
            or plan.get('source_plan_sha256') != PLAN_SHA256
            or sha256_file(PLAN_DIRECTORY/'plan.json') != PLAN_SHA256
            or receipt.get('existing_values_preserved') is not True
            or receipt.get('market_watermark_unchanged') is not True
            or receipt.get('formal_schema_uuids_unchanged') is not True
            or receipt.get('client_sample_rows',0)<=0
            or receipt.get('candidate_rows',0)+receipt.get('held_timestamp_rows',0) != 21903777
            or receipt.get('metadata_updated') != len(plan.get('metadata_proposals',[]))
            or plan.get('timestamp_policy') not in ('ZONEINFO','HIKYUU_SDK_FIXED_UTC8_HOLD_DST')
            or receipt.get('counts') != plan.get('counts') or set(plan.get('counts',{})) != set(TABLES)):
        raise ValueError('Extended history acceptance evidence differs')
    if sha256_file(ROOT/'held-timestamps.jsonl.gz')!=plan.get('held_timestamps_sha256'):
        raise ValueError('Held timestamp evidence changed')
    source = read(PLAN_DIRECTORY/'plan.json')
    if sum(batch['missing'] for batch in source['batches']) != receipt['candidate_rows']+receipt['held_timestamp_rows']:
        raise ValueError('Extended history candidate count differs')
    if not 0<=receipt['metadata_updated']<=3554 or not 0<=receipt['held_timestamp_rows']<21903777:
        raise ValueError('Extended metadata or held timestamp scope differs')
    total = 0
    for name,kinds in plan['counts'].items():
        if set(kinds)!={'EQUITY','INDEX','FUND'}:
            raise ValueError('Extended category count scope differs')
        for markets in kinds.values():
            if set(markets)!={'BJ','SH','SZ'} or any(type(value) is not int or value<0 for value in markets.values()):
                raise ValueError('Extended market counts differ')
            total += sum(markets.values())
    if total!=receipt['candidate_rows']:
        raise ValueError('Extended category totals differ')
    return dict(plan=plan, receipt=receipt, source=source)


def _extended_count(name, kind=None, market=None, *, before=None, release=None):
    release = load_release() if release is None else release
    if not release or name not in TABLES:
        return 0
    if before is not None:
        index = added_dates(name)
        scope = {(row['market'].encode(),row['code'].encode()):row['kind'] for row in release['source']['scope']}
        import numpy as np
        return sum(int(np.searchsorted(dates,before)) for key,dates in index.items()
                   if (market is None or key[0].decode()==market) and (kind is None or scope[key]==kind))
    kinds = (kind,) if kind else ('EQUITY','INDEX','FUND')
    markets = (market,) if market else ('BJ','SH','SZ')
    return sum(release['plan']['counts'][name][k][m] for k in kinds for m in markets)


def count(name, kind=None, market=None, *, before=None, release=None):
    from hikyuu_minute_gap_release import count as minute_count
    return (_extended_count(name,kind,market,before=before,release=release)
            + minute_count(name,kind,market,before))


def apply_expectations(expected):
    release = load_release()
    result = {table:dict(values) for table,values in expected.items()}
    if release:
        for name,table in TABLES.items():
            full = 'hku_data.'+table
            if full in result:
                for market in result[full]:
                    result[full][market] += count(name,market=market,release=release)
    from hikyuu_minute_gap_release import TABLES as minute_tables, count as minute_count
    for name,table in minute_tables.items():
        if 'hku_data.'+table in result:
            for market in result['hku_data.'+table]:
                result['hku_data.'+table][market] += minute_count(name,market=market)
    return result


def first_dates():
    import datetime as dt
    from zoneinfo import ZoneInfo
    import hikyuu_minute_gap_release as minute_release
    result = {table:'2024-03-07' for table in ('hku_data.day_k','hku_data.min_k','hku_data.min5_k')}
    release = load_release()
    if release:
        result['hku_data.day_k'] = release['plan']['first_day']
    # Derive the new bound from accepted candidate bytes, never from the live
    # minimum being audited. A stray earlier live row must still fail equality.
    # This path also runs under /usr/bin/python3 for the chenhao census.
    # Keep it standard-library-only; NumPy belongs to bulk hash filtering.
    minutes = minute_release.load_release()
    tables = {'1MIN':'hku_data.min_k','5MIN':'hku_data.min5_k'}
    for batch in minutes['plan']['batches'] if minutes else []:
        table = tables.get(batch['period'])
        if table is None:
            continue
        values = minute_release.decode(minute_release.payload_path(batch),batch)
        if values:
            first = min(values)
            result[table] = min(result[table],dt.datetime.fromtimestamp(
                first,ZoneInfo('Asia/Shanghai')).date().isoformat())
    return result


def dtype(name):
    import numpy as np
    if name not in TABLES and name not in ('1MIN','5MIN','15MIN','30MIN','60MIN'):
        raise ValueError('Unexpected extended period')
    fields = [('market','S2'),('code','S6')] if name=='DAY' else [
        ('market_size','u1'),('market','S2'),('code_size','u1'),('code','S6')]
    return np.dtype(fields+[(field,'<u4') for field in FIELDS[2:7]]
                    +[(field,'<u8') for field in FIELDS[7:]], align=False)


def eligible(values, policy):
    import numpy as np
    if policy=='ZONEINFO':
        return np.ones(len(values),dtype=bool)
    if policy=='HIKYUU_SDK_FIXED_UTC8_HOLD_DST':
        # Select compatible original bytes; never shift or rewrite a source timestamp.
        return (values['date'].astype(np.uint64)+8*3600)%86400==0
    raise ValueError('Unreviewed historical timestamp policy')


def candidate_payloads(path,name,policy):
    if name not in TABLES or policy not in ('ZONEINFO','HIKYUU_SDK_FIXED_UTC8_HOLD_DST'):
        raise ValueError('Unexpected candidate encoding policy')
    layout = struct.Struct('<2s6sIIIIIQQ' if name=='DAY' else '<B2sB6sIIIIIQQ')
    result = {}
    for row in layout.iter_unpack(Path(path).read_bytes()):
        market,code,payload = (row[0],row[1],row[2:]) if name=='DAY' else (row[1],row[3],row[4:])
        if name!='DAY' and (row[0]!=2 or row[2]!=6):
            raise ValueError('Unexpected RowBinary string width')
        if policy=='HIKYUU_SDK_FIXED_UTC8_HOLD_DST' and (payload[0]+28800)%86400:
            continue
        key = market.decode(),code.decode()
        if payload[0] in result.setdefault(key,{}):
            raise ValueError('Duplicate accepted candidate key')
        result[key][payload[0]] = payload
    return result


@lru_cache(maxsize=5)
def added_dates(name):
    """Compact per-identity date arrays, not millions of Python tuple keys."""
    import numpy as np
    release = load_release()
    if not release or name not in TABLES:
        return {}
    result = {}
    for batch in release['source']['batches']:
        if batch['period']!=name:
            continue
        path = (PLAN_DIRECTORY/batch['file']).resolve()
        if path.parent != (PLAN_DIRECTORY/'candidates').resolve() or sha256_file(path)!=batch['sha256']:
            raise ValueError('Accepted extended candidate changed')
        values = np.fromfile(path,dtype=dtype(name))
        if values.nbytes!=batch['bytes'] or len(values)!=batch['missing']:
            raise ValueError('Accepted extended candidate width/count differs')
        values = values[eligible(values,release['plan']['timestamp_policy'])]
        if not len(values):
            continue
        edges = np.r_[0,np.flatnonzero((values['market'][1:]!=values['market'][:-1])
                        |(values['code'][1:]!=values['code'][:-1]))+1,len(values)]
        for start,end in zip(edges[:-1],edges[1:]):
            key = bytes(values['market'][start]),bytes(values['code'][start])
            dates = values['date'][start:end].copy()
            if key in result or np.any(dates[1:]<=dates[:-1]):
                raise ValueError('Extended key index is duplicated or unordered')
            result[key] = dates
    return result


def remove_added(data, name, index):
    """Audit-only filtering: retain every original row, including duplicates."""
    import numpy as np
    values = np.frombuffer(data,dtype=dtype(name))
    keep = np.ones(len(values),dtype=bool)
    if not len(values):
        return data
    edges = np.r_[0,np.flatnonzero((values['market'][1:]!=values['market'][:-1])
                    |(values['code'][1:]!=values['code'][:-1]))+1,len(values)]
    for start,end in zip(edges[:-1],edges[1:]):
        dates = index.get((bytes(values['market'][start]),bytes(values['code'][start])))
        if dates is None or not len(dates):
            continue
        actual = values['date'][start:end]
        offsets = np.searchsorted(dates,actual)
        in_bounds = offsets<len(dates)
        selected = np.zeros(len(actual),dtype=bool)
        selected[in_bounds] = dates[offsets[in_bounds]]==actual[in_bounds]
        keep[start:end] = ~selected
    return values[keep].tobytes()


def baseline_query(db, sql, name, *, original=None):
    from hikyuu_minute_gap_release import TABLES as minute_tables, added_dates as minute_dates
    index = minute_dates(name)
    if (name not in TABLES or load_release() is None) and not index:
        if callable(getattr(type(db),'rowbinary_digest',None)):
            return db.rowbinary_digest(sql)
        return (original or rowbinary_query)(db,sql)
    table = TABLES.get(name,minute_tables.get(name))
    if not (sql.startswith('SELECT '+','.join(FIELDS)+' FROM hku_data.'+table+' ')
            or sql.startswith('SELECT k.'+',k.'.join(FIELDS)+' FROM hku_data.'+table+' AS k ')):
        raise ValueError('Baseline filtering requires the exact formal RowBinary field order')
    if name in TABLES:
        index = added_dates(name)
    if callable(getattr(type(db),'rowbinary_digest',None)):
        return db.rowbinary_digest(sql,width=dtype(name).itemsize,
                                   transform=lambda data:remove_added(data,name,index))
    settings = dict(readonly=1,max_threads=4,max_execution_time=1800,max_memory_usage=8589934592,
                    max_rows_to_read=3000000000,max_result_rows=0,max_result_bytes=0,wait_end_of_query=1)
    request = urllib.request.Request(db.auth['url'].rstrip('/')+'/?'+urllib.parse.urlencode(settings),
        data=(sql+' FORMAT RowBinary').encode(),headers={'X-ClickHouse-User':db.auth['usr'],
        'X-ClickHouse-Key':db.auth['pwd']})
    width = dtype(name).itemsize
    digest,size,pending = hashlib.sha256(),0,b''
    with urllib.request.build_opener(urllib.request.ProxyHandler({})).open(request,timeout=1900) as response:
        for chunk in iter(lambda:response.read(1024*1024),b''):
            pending += chunk
            length = len(pending)//width*width
            if length:
                filtered = remove_added(pending[:length],name,index)
                digest.update(filtered)
                size += len(filtered)
                pending = pending[length:]
    if pending:
        raise ValueError('Incomplete RowBinary baseline response')
    return dict(bytes=size,sha256=digest.hexdigest())


def assert_resolved(own_plan=None):
    attempt = ROOT/'publish-attempt.json'
    if attempt.exists() and own_plan!=PLAN_SHA256:
        journal=read(attempt)
        if journal.get('status')!='COMPLETE' or load_release() is None:
            raise ValueError('An extended-history publication is unresolved; daily writes must wait')
        report=Path(journal.get('acceptance_report','')).resolve()
        if (report.name!='report.json' or report.parent.parent!=ROOT.resolve()
                or not report.parent.name.startswith('acceptance_run_')
                or sha256_file(report)!=journal.get('acceptance_sha256')
                or read(report).get('status')!='HIKYUU_TDX_EXTENDED_HISTORY_PUBLISHED_AND_ACCEPTED'):
            raise ValueError('Extended-history acceptance receipt is unresolved')


def verify_targets(db, accepted=None, *, progress=None):
    """Verify every added payload and every protected original per-identity hash."""
    import datetime as dt
    from hikyuu_minute_gap_release import verify_targets as verify_minutes
    minute_result = verify_minutes(db)
    accepted = load_release() if accepted is None else accepted
    if not accepted:
        return minute_result
    source = accepted['source']
    if 'schema' in source and schema_snapshot(db,[dict(name=name,target_table=table) for name,table in TABLES.items()])!=source['schema']:
        raise ValueError('Extended formal schema or UUID differs')
    end = (dt.date.fromisoformat(source['captured_through'])+dt.timedelta(days=1)).isoformat()
    verified = 0
    for number,batch in enumerate(source['batches'],1):
        name = batch['period']
        if progress:
            progress(dict(period=name,batch=number,total_batches=len(source['batches']),
                          market=batch['market'],candidate_file=batch['file']))
        path = PLAN_DIRECTORY/batch['file']
        if sha256_file(path)!=batch['sha256']:
            raise ValueError('Accepted extended source changed')
        added = candidate_payloads(path,name,accepted['plan']['timestamp_policy'])
        rows=[]
        # Bound each response after the DAY window expanded to full history.
        # Every identity is still read and compared; no saved batch is skipped.
        for offset in range(0,len(batch['identities']),8):
            selected=batch['identities'][offset:offset+8]
            query = ('SELECT toString(code) AS code,groupArray(tuple(toUInt32(date),open,high,low,close,amount,volume)) AS payloads '
                'FROM hku_data.'+TABLES[name]+" PREWHERE market='"+batch['market']+"' AND code IN ("
                +','.join("'"+row['code']+"'" for row in selected)+')'
                +" WHERE date<toDateTime('"+end+" 00:00:00','Asia/Shanghai') GROUP BY code")
            rows.extend(db.rows(query,max_rows_to_read=50000000))
        current = {row['code']:row['payloads'] for row in rows}
        if len(current)!=len(rows) or set(current)-{row['code'] for row in batch['identities']}:
            raise ValueError('Unexpected extended audit identity')
        for proof in batch['identities']:
            key = proof['market'],proof['code']
            candidates = added.get(key,{})
            original,seen = [],set()
            for payload in current.get(key[1],[]):
                payload = tuple(int(item) for item in payload)
                if payload[0] in candidates:
                    if payload!=candidates[payload[0]] or payload[0] in seen:
                        raise ValueError('Extended payload or duplicate multiplicity differs')
                    seen.add(payload[0])
                else:
                    original.append(payload)
            digest = hashlib.sha256()
            for payload in sorted(original):
                digest.update(encode_rowbinary(dict(zip(FIELDS,(*key,*payload))),name))
            if len(seen)!=len(candidates) or len(original)!=proof['live_rows'] or digest.hexdigest()!=proof['live_before_sha256']:
                raise ValueError('Extended key coverage or protected original hash differs')
            verified += len(seen)
    if verified!=accepted['receipt']['candidate_rows']:
        raise ValueError('Extended exact verification total differs')
    proposals=accepted['plan'].get('metadata_proposals',[])
    if proposals:
        rows=db.rows('SELECT market,code,startDate FROM hku_base.stock ORDER BY market,code')
        starts={(row['market'],row['code']):int(row['startDate']) for row in rows}
        if len(starts)!=len(rows) or any(starts.get((row['market'],row['code']),99999999)>row['proposed']['startDate'] for row in proposals):
            raise ValueError('Extended DAY history is hidden by a later security startDate')
    return dict(status='EXTENDED_NATIVE_HISTORY_AND_ORIGINAL_PAYLOADS_EXACT',rows=verified,
                minute_gaps=minute_result,
                periods=list(TABLES),captured_through=source['captured_through'],
                held_timestamp_rows=accepted['receipt'].get('held_timestamp_rows',0))
