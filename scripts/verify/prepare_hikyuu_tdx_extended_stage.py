"""Build five owned missing-key stages; never write formal data or metadata.

Reconstruct every candidate from the pinned TDX source and current formal rows
before any CREATE. Existing differing values remain protected by exact hashes.
"""
from collections import Counter
from contextlib import ExitStack, contextmanager
import argparse
import hashlib
import json
from pathlib import Path
import tempfile
import urllib.error
import urllib.parse
import urllib.request
import uuid

import prepare_hikyuu_tdx_extended_additions as additions
import review_hikyuu_tdx_extended_plan as review
from hikyuu_daily_incremental import CONTROL as DAILY_CONTROL, FIELDS, rowbinary_query
from hikyuu_daily_recovery import assert_no_unresolved_writes


CONTROL = additions.BASE/'tdx_extended_import_20261022'
PLAN_SHA256 = '7bd6689ed5de988d2fd2eba45af999247e617bbf0d73aa6b1df2c4d586995d61'
DETAIL_SHA256 = {
    'comparisons.jsonl.gz':'0890715ec8160eef76dff914a23d48f665b361268863b6dd07f32c176b30f0bc',
    'conflicts.jsonl.gz':'e793ab74617f596a97f85ded6fde1456b2eb5537bf81163fcbc301c733bd7630'}
TARGETS = {'DAY':'day_k', 'WEEK':'week_k', 'MONTH':'month_k',
           'QUARTER':'quarter_k', 'YEAR':'year_k'}
STAGES = {name:'tdx_extended_'+name.lower()+'_stage_20261022' for name in TARGETS}
SYSTEMD_LOCK = Path('/run/lock/data-platform/hikyuu-daily-incremental.lock')
SUCCESS = 'HIKYUU_TDX_EXTENDED_FIVE_STAGES_BUILT_AND_EXACTLY_VERIFIED'


class DigestSink:
    def __init__(self):
        self.digest, self.size = hashlib.sha256(), 0

    def write(self, value):
        self.digest.update(value)
        self.size += len(value)

    def proof(self):
        return dict(bytes=self.size, sha256=self.digest.hexdigest())


class Discard:
    def write(self, _value):
        pass


def pinned_inputs(directory):
    directory = Path(directory).resolve()
    if directory.parent != review.CONTROL.resolve() or not directory.name.startswith('run_'):
        raise ValueError('Review escaped its evidence root')
    result = review.read(directory/'report.json')
    if (result.get('status') != review.SUCCESS or result.get('production_writes') is not False
            or result.get('plan_sha256') != PLAN_SHA256 or result.get('fresh_source_unavailable') != 0
            or result.get('input_detail_sha256') != DETAIL_SHA256
            or result.get('metadata_held') != 0):
        raise ValueError('Expected the accepted read-only evidence review')
    manifest = review.read(directory/'evidence-sha256.json')
    if set(manifest) != {'conflict-profiles.json','metadata-data-start-proposals.json',
                         'source-tail-review.json','fresh-source-tail-checks.json'}:
        raise ValueError('Review evidence manifest differs')
    for name, digest in manifest.items():
        if additions.sha256_file(directory/name) != digest:
            raise ValueError('Review evidence changed: '+name)
    plan_directory = additions.CONTROL/'run_t9ilbsup'
    plan, receipt = review.load_plan(plan_directory, PLAN_SHA256)
    for name, digest in DETAIL_SHA256.items():
        if additions.sha256_file(plan_directory/name) != digest:
            raise ValueError('Accepted comparison detail changed')
    proposals, held, _ = review.review_metadata(plan_directory/'comparisons.jsonl.gz', plan)
    if review.read(directory/'metadata-data-start-proposals.json') != dict(proposals=proposals, held=held):
        raise ValueError('DAY data-start proposals differ from pinned comparison')
    if Counter(row['kind'] for row in proposals) != {'EQUITY':2468,'INDEX':474,'FUND':612}:
        raise ValueError('Reviewed metadata proposal scope differs')
    if (set(plan['periods']) != set(TARGETS) or receipt.get('duplicate_live_rows') != 0
            or receipt.get('missing_rows') != 21903777 or receipt.get('conflicting_existing_rows') != 3009960
            or any(batch['target_table'] != TARGETS.get(batch['period']) for batch in plan['batches'])):
        raise ValueError('Reviewed append scope differs')
    scope, cutoff, sources = additions.validate_sources(plan['source_directory'])
    if (scope != plan['scope'] or cutoff != plan['captured_through']
            or additions.sha256_file(Path(plan['source_directory'])/'source-policy.json')
            != plan['source_policy_sha256']):
        raise ValueError('Pinned original sources differ from append plan')
    return plan_directory, plan, receipt, proposals, sources


def formal_snapshot(db, plan):
    periods = [dict(name=name, target_table=table) for name,table in TARGETS.items()]
    if additions.schema_snapshot(db, periods) != plan['schema']:
        raise ValueError('Formal schema or UUID changed')
    rows = db.rows('SELECT market,code,name,type,valid,startDate,endDate FROM hku_base.stock ORDER BY market,code')
    by_key = {(row['market'],row['code']):row for row in rows}
    if len(by_key)!=len(rows):
        raise ValueError('Duplicate security metadata keys')
    if any(by_key.get((row['market'],row['code'])) != row for row in plan['metadata_before']):
        raise ValueError('Reviewed security metadata changed; this tool does not modify formal data')
    pending = db.rows("SELECT database,table,mutation_id FROM system.mutations WHERE NOT is_done AND "
        "((database='hku_base' AND table='stock') OR (database='hku_data' AND table IN ("
        +','.join("'"+name+"'" for name in (*TARGETS.values(),*STAGES.values()))+')))')
    if pending:
        raise ValueError('An affected table has unfinished mutations')
    return dict(metadata=rows, market=db.rows(
        "SELECT market,lastDate FROM hku_base.market ORDER BY market"))


def recheck_candidates(db, directory, plan, sources):
    """Prove the exact proposed bytes are still source-only missing keys."""
    scope = {(row['market'],row['code']):row for row in plan['scope']}
    market_digests = {name:{market:DigestSink() for market in additions.MARKETS} for name in TARGETS}
    for batch in plan['batches']:
        name, market = batch['period'], batch['market']
        period = dict(name=name, target_table=TARGETS[name])
        live = additions.read_live(db, period, market, [row['code'] for row in batch['identities']],
                                   plan['captured_through'])
        current = {row['code']:row['payloads'] for row in live}
        allowed = {row['code'] for row in batch['identities']}
        if len(current)!=len(live) or set(current)-allowed:
            raise ValueError('Unexpected formal identity during recheck')
        digest = DigestSink()
        for proof in batch['identities']:
            key = proof['market'], proof['code']
            if key[0]!=market or key not in scope:
                raise ValueError('Candidate batch identity scope changed')
            identity = scope[key]
            path = Path(plan['source_directory'])/name.lower()/(market.lower()+key[1]+'.rowbinary')
            source = additions.decode_source(path, name, identity, sources[name][key])
            comparison = additions.compare_identity(source, current.get(key[1], []), identity,
                                                     name, Discard(), digest)
            if any(comparison[field] != proof[field] for field in ('live_rows','live_before_sha256')):
                raise ValueError('Formal payload changed since accepted comparison: '+name+' '+''.join(key))
        if digest.proof() != {field:batch[field] for field in ('bytes','sha256')}:
            raise ValueError('Missing-key bytes no longer match the reviewed source-only candidate')
        path = directory/batch['file']
        # Source candidate packing order is market, then code, then date.
        with path.open('rb') as stream:
            for chunk in iter(lambda:stream.read(1024*1024), b''):
                market_digests[name][market].write(chunk)
    return {name:{market:digest.proof() for market,digest in markets.items()}
            for name,markets in market_digests.items()}


def stage_metadata(db):
    rows = db.rows("SELECT name,toString(uuid) AS uuid FROM system.tables WHERE database='hku_data' AND name IN ("
                   +','.join("'"+name+"'" for name in STAGES.values())+') ORDER BY name')
    return {row['name']:row['uuid'] for row in rows}


def stage_columns(db, name):
    table = STAGES[name]
    rows = db.rows("SELECT name,type FROM system.columns WHERE database='hku_data' AND table='"
                   +table+"' ORDER BY position")
    expected = [('market','FixedString(2)' if name=='DAY' else 'String'),
                ('code','FixedString(6)' if name=='DAY' else 'String'),('date','DateTime')]
    expected += [(field,'UInt32') for field in FIELDS[3:7]]+[(field,'UInt64') for field in FIELDS[7:]]
    if [(row['name'],row['type']) for row in rows] != expected:
        raise ValueError('Owned stage schema differs from official encoding')


def stage_query(name, batch=None, market=None):
    if name not in STAGES:
        raise ValueError('Only the five exact owned stages may be read')
    query = 'SELECT '+','.join(FIELDS)+' FROM hku_data.'+STAGES[name]
    if batch is not None:
        if batch['period']!=name or batch['market'] not in additions.MARKETS:
            raise ValueError('Stage read batch is invalid')
        codes = [row['code'] for row in batch['identities']]
        if (not codes or len(codes)!=len(set(codes)) or any(
                row['market']!=batch['market'] or not additions.re.fullmatch('[0-9]{6}',row['code'])
                for row in batch['identities'])):
            raise ValueError('Stage read identities are invalid')
        query += " PREWHERE market='"+batch['market']+"' AND code IN ("+','.join("'"+code+"'" for code in codes)+')'
    elif market in additions.MARKETS:
        query += " PREWHERE market='"+market+"'"
    elif market is not None:
        raise ValueError('Stage read market is invalid')
    return query+' ORDER BY market,code,date'


def post_stage(db, name, query_id, path=None):
    if name not in STAGES:
        raise ValueError('Write outside five exact stage names is forbidden')
    settings = dict(async_insert=0, wait_end_of_query=1, query_id=query_id,
                    max_execution_time=1800, max_memory_usage=8589934592)
    if path is None:
        payload = ('CREATE TABLE hku_data.'+STAGES[name]+' AS hku_data.'+TARGETS[name]).encode()
    else:
        settings['query'] = 'INSERT INTO hku_data.'+STAGES[name]+' ('+','.join(FIELDS)+') FORMAT RowBinary'
        payload = Path(path).read_bytes()
    request = urllib.request.Request(db.auth['url'].rstrip('/')+'/?'+urllib.parse.urlencode(settings),
        data=payload, method='POST', headers={'X-ClickHouse-User':db.auth['usr'],
            'X-ClickHouse-Key':db.auth['pwd'], 'Content-Type':'application/octet-stream'})
    try:
        with urllib.request.build_opener(urllib.request.ProxyHandler({})).open(request, timeout=1900) as response:
            return response.read()
    except urllib.error.HTTPError as exc:
        detail = exc.read(4096).decode(errors='replace')
        if db.auth['pwd']:
            detail = detail.replace(db.auth['pwd'], '[REDACTED]')
        raise ValueError('Stage HTTP '+str(exc.code)+': '+detail[:700]) from None


def may_send(actual, batch, attempted):
    if actual == {field:batch[field] for field in ('bytes','sha256')}:
        return False
    if actual['bytes']:
        raise ValueError('Owned stage batch is partial or conflicting; never delete or overwrite')
    if attempted:
        raise ValueError('Previous stage insert is uncertain; never resend an empty uncertain batch')
    return True


def build(db, directory, plan, market_proofs):
    path = CONTROL/'build-attempt.json'
    attempt = review.read(path) if path.exists() else dict(plan_sha256=PLAN_SHA256, tables={}, batches={})
    if attempt.get('plan_sha256') != PLAN_SHA256:
        raise ValueError('Stage ownership journal belongs to another plan')
    metadata = stage_metadata(db)
    if any(table not in attempt['tables'] or attempt['tables'][table].get('uuid')!=value
           for table,value in metadata.items()):
        raise ValueError('Existing stage is not owned by this reviewed journal; never adopt it')
    inserted = reused = created = empty = 0
    for name in TARGETS:
        table = STAGES[name]
        if table not in metadata:
            if table in attempt['tables']:
                raise ValueError('Stage creation is uncertain or an owned stage disappeared')
            query_id = 'hikyuu-extended-create-'+uuid.uuid4().hex
            attempt['tables'][table] = dict(query_id=query_id, state='MAYBE')
            additions.durable_json(path, attempt)
            post_stage(db, name, query_id)
            created += 1
            metadata = stage_metadata(db)
            if table not in metadata:
                raise ValueError('Stage CREATE returned without the expected table')
            attempt['tables'][table].update(uuid=metadata[table], state='CREATED')
            additions.durable_json(path, attempt)
        if attempt['tables'].get(table, {}).get('uuid') != metadata.get(table):
            raise ValueError('Newly appeared stage is not owned by this journal; never adopt it')
        stage_columns(db, name)
        for batch in (row for row in plan['batches'] if row['period']==name):
            marker = batch['file']
            actual = rowbinary_query(db, stage_query(name, batch=batch), max_rows=50000000)
            if may_send(actual, batch, marker in attempt['batches']):
                query_id = 'hikyuu-extended-stage-'+uuid.uuid4().hex
                attempt['batches'][marker] = dict(query_id=query_id, state='MAYBE')
                additions.durable_json(path, attempt)
                post_stage(db, name, query_id, directory/batch['file'])
                inserted += 1
                if rowbinary_query(db, stage_query(name, batch=batch), max_rows=50000000) != {
                        field:batch[field] for field in ('bytes','sha256')}:
                    raise ValueError('Stage insert failed exact readback')
            else:
                if batch['missing']:
                    reused += 1
                else:
                    empty += 1
            attempt['batches'][marker] = dict(attempt['batches'].get(marker, {}), state='EXACT')
            additions.durable_json(path, attempt)
        for market in additions.MARKETS:
            if rowbinary_query(db, stage_query(name, market=market), max_rows=50000000) != market_proofs[name][market]:
                raise ValueError('Stage market content differs from pinned candidate packing')
        counts = db.rows('SELECT count() AS rows FROM hku_data.'+table)[0]['rows']
        if counts != sum(row['missing'] for row in plan['batches'] if row['period']==name):
            raise ValueError('Stage contains extra or duplicate identities')
        if stage_metadata(db) != metadata:
            raise ValueError('Owned stage UUID changed during construction')
        print(json.dumps(dict(period=name, stage_status='EXACT'), separators=(',',':')), flush=True)
    attempt['status'] = 'STAGES_EXACT_PENDING_FORMAL_RECHECK'
    additions.durable_json(path, attempt)
    return dict(stage_uuids=metadata, inserted_batches=inserted, reused_batches=reused,
                empty_batches=empty, created_tables=created, database_writes_this_run=bool(created+inserted))


@contextmanager
def locks():
    import fcntl
    SYSTEMD_LOCK.parent.mkdir(parents=True, exist_ok=True)
    DAILY_CONTROL.mkdir(parents=True, exist_ok=True)
    with ExitStack() as stack:
        for path in (SYSTEMD_LOCK, DAILY_CONTROL/'runner.lock', DAILY_CONTROL/'writer.lock', CONTROL/'writer.lock'):
            lock = stack.enter_context(path.open('a'))
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        assert_no_unresolved_writes(DAILY_CONTROL)
        yield


def run(db, review_directory, output, execute):
    directory, plan, receipt, proposals, sources = pinned_inputs(review_directory)
    before = formal_snapshot(db, plan)
    print('{"phase":"RECHECKING_SOURCE_CANDIDATES_AND_EXISTING_VALUES"}', flush=True)
    proofs = recheck_candidates(db, directory, plan, sources)
    free = int(db.rows("SELECT free_space FROM system.disks WHERE name='default'")[0]['free_space'])
    needed = 3*sum(batch['bytes'] for batch in plan['batches'])
    if free<=needed:
        raise ValueError('Insufficient disk headroom for stages and later append')
    if formal_snapshot(db, plan) != before:
        raise ValueError('Formal directory or market watermark changed during preflight')
    additions.durable_json(output/'preflight.json', dict(plan_sha256=PLAN_SHA256,
        review_directory=str(Path(review_directory).resolve()), stage_tables=STAGES,
        market_proofs=proofs, metadata_proposals=proposals, formal_before=before,
        candidate_rows=receipt['missing_rows'], conservative_headroom_bytes=free-needed))
    built = build(db, directory, plan, proofs) if execute else {}
    if formal_snapshot(db, plan) != before:
        raise ValueError('Formal metadata or watermark changed during isolated staging')
    if execute:
        print('{"phase":"VERIFYING_EXISTING_VALUES_UNCHANGED"}', flush=True)
    if execute and recheck_candidates(db, directory, plan, sources) != proofs:
        raise ValueError('Formal payload changed during isolated staging')
    if execute:
        attempt_path = CONTROL/'build-attempt.json'
        attempt = review.read(attempt_path)
        attempt.update(status=SUCCESS, verified_run_directory=str(output))
        additions.durable_json(attempt_path, attempt)
    result = dict(status=SUCCESS if execute else 'HIKYUU_TDX_EXTENDED_STAGE_PREFLIGHT_VERIFIED_NO_WRITES',
        production_writes=bool(execute), formal_kline_writes=False, metadata_writes=False,
        captured_through=plan['captured_through'], plan_sha256=PLAN_SHA256,
        candidate_rows=receipt['missing_rows'], existing_values_preserved=True,
        metadata_proposals=len(proposals), stage_tables=STAGES if execute else {},
        target_recheck_required_before_publish=True,
        formal_schema_uuids_unchanged=True, market_watermark_unchanged=True,
        preflight_sha256=additions.sha256_file(output/'preflight.json'),
        builder_sha256=additions.sha256_file(Path(__file__)), report_directory=str(output), **built)
    return result


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--review-directory', required=True)
    parser.add_argument('--build', action='store_true')
    args = parser.parse_args()
    CONTROL.mkdir(parents=True, exist_ok=True)
    output = Path(tempfile.mkdtemp(prefix='run_', dir=CONTROL))
    report = dict(status='HIKYUU_TDX_EXTENDED_STAGE_STOPPED_REQUIRES_REVIEW', production_writes=False,
                  formal_kline_writes=False, metadata_writes=False, report_directory=str(output))
    code = 0
    try:
        with locks():
            report = run(additions.MinuteDB(additions.load_auth()), args.review_directory, output, args.build)
    except BlockingIOError:
        report.update(status='HIKYUU_TDX_EXTENDED_STAGE_DEFERRED_DAILY_BUSY_NO_WRITES',
                      production_writes=False, database_writes_this_run=False)
        code = 75
    except Exception as exc:
        attempt = CONTROL/'build-attempt.json'
        report.update(production_writes=None if attempt.exists() else False,
                      error_type=type(exc).__name__, error=str(exc)[:900])
        code = 1
    additions.durable_json(output/'report.json', report)
    keys = ('status','production_writes','database_writes_this_run','formal_kline_writes','metadata_writes','captured_through',
            'candidate_rows','metadata_proposals','existing_values_preserved','formal_schema_uuids_unchanged',
            'market_watermark_unchanged','inserted_batches','reused_batches','empty_batches','error_type','error','report_directory')
    print(json.dumps({key:report[key] for key in keys if key in report}, ensure_ascii=False, separators=(',',':')), flush=True)
    return code


if __name__=='__main__':
    raise SystemExit(main())
