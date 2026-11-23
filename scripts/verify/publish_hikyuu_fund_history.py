"""Append the reviewed fund stages, align fund metadata and verify clients.

Only the pinned 2159 fund identities may reach formal K-line tables. Two held
identities remain staged. No formal schema or table identity is replaced, no
K-line row is deleted, and the shared stock/index market watermark is untouched.
"""
from contextlib import ExitStack, contextmanager
import datetime as dt
import hashlib
import json
import os
from pathlib import Path
import subprocess
import tempfile
import urllib.error
import urllib.parse
import urllib.request
import uuid
from zoneinfo import ZoneInfo

import prepare_hikyuu_fund_import as stage
from hikyuu_daily_incremental import (
    CLIENT_USER, CLIENT_WORKER, CONTROL as DAILY_CONTROL, FIELDS,
    client_verify as core_client_verify, rowbinary_query)
from hikyuu_daily_recovery import assert_no_unresolved_writes
from hikyuu_fund_release import (
    HELD, IMPORT_PLAN_SHA256, POLICY, ROOT, SUCCESS, batch_path, scope,
    validate_plan, validate_publication)
from test_qmt_isolated import PYTHON, compare_client


STOCK_FIELDS = ('market', 'code', 'name', 'type', 'valid', 'startDate', 'endDate')
DATE_BATCH = 128
SYSTEMD_LOCK = Path('/run/lock/data-platform/hikyuu-daily-incremental.lock')


def fixed_inputs(db):
    imported, receipt = stage.load_plan(ROOT)
    if receipt['plan_sha256'] != IMPORT_PLAN_SHA256:
        raise ValueError('Fund stage plan differs from the reviewed server receipt')
    built = stage.capture.read_json(ROOT / 'build.json')
    journal = stage.capture.read_json(ROOT / 'build-attempt.json')
    if (built.get('status') != 'HIKYUU_FUND_STAGES_BUILT_AND_FULLY_VERIFIED'
            or built.get('plan_sha256') != IMPORT_PLAN_SHA256
            or journal.get('plan_sha256') != IMPORT_PLAN_SHA256
            or built.get('stage_table_count') != 10
            or len(imported['metadata_candidates']) != 8
            or len(imported['metadata_date_adjustments']) != 1027
            or {(row['market'], row['code']) for row in imported['metadata_held']} != HELD):
        raise ValueError('Fund stage or metadata review receipt differs')
    if stage.schema_contract(db, stage.period_registry()) != imported['schema']:
        raise ValueError('Formal K-line schema changed after staging')
    if stage.stock_schema(db) != imported['stock_schema']:
        raise ValueError('Formal stock metadata table identity changed')
    key_uses = db.rows("SELECT sum(is_in_partition_key+is_in_sorting_key+is_in_primary_key) AS key_uses "
                       "FROM system.columns WHERE database='hku_base' AND `table`='stock' AND name='startDate'")
    if key_uses != [{'key_uses':0}]:
        raise ValueError('Fund startDate is part of a table key; no mutation is allowed')
    table_names = [row['target_table'] for row in imported['periods']]+list(stage.STAGES.values())
    pending = stage.read_rows(db,"SELECT database,`table`,mutation_id FROM system.mutations WHERE NOT is_done AND "
                            "((database='hku_base' AND `table`='stock') OR (database='hku_data' AND `table` IN ("
                            +','.join("'"+name+"'" for name in table_names)+')))')
    if pending:
        raise ValueError('A reviewed fund target or metadata table has a pending mutation')
    current = stage.stage_meta(db)
    for item in imported['periods']:
        name = item['stage_table']
        if (name not in current or current[name]['uuid'] != built['stage_uuids'].get(name)
                or current[name]['uuid'] != journal['tables'].get(name, {}).get('uuid')):
            raise ValueError('Fund stage UUID or ownership changed')
        stage.verify_stage(db, item)
    return imported, built


def metadata_rows(db, identities=None):
    sql = 'SELECT '+','.join(STOCK_FIELDS)+' FROM hku_base.stock'
    if identities is not None:
        sql += ' WHERE (market,code) IN '+stage.key_filter(identities)
    rows = db.rows(sql+' ORDER BY market,code')
    keys = [(row['market'], row['code']) for row in rows]
    if len(keys) != len(set(keys)):
        raise ValueError('Duplicate security metadata keys')
    return rows


def choose_publish_batches(item):
    """Keep exact source bytes; exclude the two held identities in every period."""
    import numpy as np
    batches, markets = [], {}
    for market in stage.MARKETS:
        digest = hashlib.sha256()
        row_count = byte_count = 0
        for batch in item['batches']:
            if batch['market'] != market:
                continue
            identities = [row for row in batch['identities'] if (row['market'], row['code']) not in HELD]
            if not identities:
                continue
            filename = batch['file']
            data = batch_path(filename).read_bytes()
            if len(identities) != len(batch['identities']):
                values = np.frombuffer(data, dtype=stage.row_dtype(item['name'], np))
                keep = np.ones(len(values), dtype=bool)
                for held_market, code in HELD:
                    keep &= ~((values['market'] == held_market.encode()) & (values['code'] == code.encode()))
                data = values[keep].tobytes()
                filename = 'publish-batches/' + Path(batch['file']).name
                destination = batch_path(filename)
                with destination.open('wb') as stream:
                    stream.write(data)
                    stream.flush()
                    os.fsync(stream.fileno())
            width = 44 if item['name'] == 'DAY' else 46
            if len(data) % width:
                raise ValueError('Fund publication binary width differs')
            rows = len(data)//width
            batches.append(dict(file=filename, market=market, identities=identities,
                                rows=rows, bytes=len(data), sha256=stage.sha256(data)))
            digest.update(data)
            row_count += rows
            byte_count += len(data)
        markets[market] = dict(rows=row_count, bytes=byte_count, sha256=digest.hexdigest())
    return dict(name=item['name'], target_table=item['target_table'], stage_table=item['stage_table'],
                batches=batches, market_rowbinary=markets)


def load_publication_plan():
    plan = stage.capture.read_json(ROOT / 'publication-plan.json')
    proof = stage.capture.read_json(ROOT / 'publication-preflight.json')
    if (proof.get('publication_plan_sha256') != stage.capture.sha256_file(ROOT / 'publication-plan.json')
            or plan.get('import_plan_sha256') != IMPORT_PLAN_SHA256
            or plan.get('publisher_sha256') != stage.capture.sha256_file(Path(__file__))):
        raise ValueError('Immutable fund publication plan differs')
    for item in plan['periods']:
        for batch in item['batches']:
            path = batch_path(batch['file'])
            if path.stat().st_size != batch['bytes'] or stage.capture.sha256_file(path) != batch['sha256']:
                raise ValueError('Fund publication source batch changed')
    return plan, proof


def prepare(db, imported):
    if (ROOT / 'publication-plan.json').is_file() and (ROOT / 'publication-preflight.json').is_file():
        return load_publication_plan()
    if (ROOT / 'publish-attempt.json').exists():
        raise ValueError('Publication journal exists without a complete publication plan')
    source = stage.capture.read_json(ROOT / 'source-capture-plan.json')
    stage.metadata_contract(db, source)
    before = metadata_rows(db, imported['identities'])
    after = {(row['market'], row['code']): dict(row) for row in before}
    for change in imported['metadata_date_adjustments']:
        key = change['market'], change['code']
        if after[key]['startDate'] != change['current_startDate']:
            raise ValueError('Reviewed fund directory date changed')
        after[key]['startDate'] = change['proposed_startDate']
    for candidate in imported['metadata_candidates']:
        after[(candidate['market'], candidate['code'])] = {field: candidate[field] for field in STOCK_FIELDS}
    (ROOT / 'publish-batches').mkdir(exist_ok=True)
    items = [choose_publish_batches(item) for item in imported['periods']]
    plan = dict(schema_version=1, import_plan_sha256=IMPORT_PLAN_SHA256, source_policy=POLICY,
                local_kline_aggregation_allowed=False,
                publisher_sha256=stage.capture.sha256_file(Path(__file__)), completed_through='2026-10-20',
                identities=[row for row in imported['identities'] if (row['market'], row['code']) not in HELD],
                held_metadata=imported['metadata_held'], metadata_candidates=imported['metadata_candidates'],
                metadata_date_adjustments=imported['metadata_date_adjustments'],
                metadata_before=before, metadata_after=[after[key] for key in sorted(after)], periods=items)
    stage.capture.durable_json(ROOT / 'publication-plan.json', plan)
    proof = dict(status='HIKYUU_FUND_PUBLICATION_PREFLIGHT_VERIFIED_NO_WRITES', production_writes=False,
                 publication_plan_sha256=stage.capture.sha256_file(ROOT / 'publication-plan.json'))
    stage.capture.durable_json(ROOT / 'publication-preflight.json', proof)
    return plan, proof


def execute(db, sql, query_id):
    settings = dict(query_id=query_id, async_insert=0, wait_end_of_query=1,
                    max_threads=4, max_execution_time=1800, max_memory_usage=8589934592,
                    max_rows_to_read=3000000000)
    request = urllib.request.Request(
        db.auth['url'].rstrip('/')+'/?'+urllib.parse.urlencode(settings), data=sql.encode(),
        headers={'X-ClickHouse-User': db.auth['usr'], 'X-ClickHouse-Key': db.auth['pwd']})
    try:
        with urllib.request.build_opener(urllib.request.ProxyHandler({})).open(request, timeout=1900) as response:
            return response.read()
    except urllib.error.HTTPError as exc:
        raise ValueError('ClickHouse HTTP %d: %s' % (exc.code, exc.read(8192).decode(errors='replace')[:1000])) from None


def append_sql(item, batch, identities):
    registry = {row['name']: row for row in stage.period_registry()}
    period = registry.get(item['name'])
    keys = {(row['market'], row['code']) for row in batch['identities']}
    allowed = {(row['market'], row['code']) for row in identities
               if row['classified_type'] in (4,5)}
    if (not period or item['target_table'] != period['target_table']
            or item['stage_table'] != stage.STAGES[item['name']] or keys & HELD
            or not keys <= allowed):
        raise ValueError('Unsafe formal fund INSERT scope or table')
    return ('INSERT INTO hku_data.'+item['target_table']+' ('+','.join(FIELDS)+') '
            'SELECT '+','.join(FIELDS)+' FROM hku_data.'+item['stage_table']
            +' WHERE (market,code) IN '+stage.key_filter(batch['identities'])+' ORDER BY market,code,date')


def batch_state(db, table, batch):
    if table not in {row['target_table'] for row in stage.period_registry()}:
        raise ValueError('Unsafe formal fund read table')
    actual = rowbinary_query(db, 'SELECT '+','.join(FIELDS)+' FROM hku_data.'+table
                             +' WHERE (market,code) IN '+stage.key_filter(batch['identities'])
                             +' ORDER BY market,code,date')
    return 'EXACT' if actual == {key: batch[key] for key in ('bytes','sha256')} else (
        'EMPTY' if actual['bytes'] == 0 else 'CONFLICT')


def target_digest(db, item, keys, market):
    selected = [key for key in keys if key[0] == market]
    if not selected:
        return dict(bytes=0, sha256=stage.sha256(b''))
    return rowbinary_query(db, 'SELECT '+','.join(FIELDS)+' FROM hku_data.'+item['target_table']
                           +' WHERE (market,code) IN '+scope(selected)+' ORDER BY market,code,date')


def verify_live(db, plan):
    keys = [(row['market'], row['code']) for row in plan['identities']]
    for item in plan['periods']:
        for market in stage.MARKETS:
            wanted = item['market_rowbinary'][market]
            if target_digest(db, item, keys, market) != {key: wanted[key] for key in ('bytes','sha256')}:
                raise ValueError('Published fund payload differs: '+item['name']+' '+market)
        # Held identities must not silently enter this release.
        extra = stage.read_rows(db, 'SELECT count() AS rows FROM hku_data.'+item['target_table']
                                +' WHERE (market,code) IN '+scope(sorted(HELD)))
        if extra != [{'rows': 0}]:
            raise ValueError('Held fund identities have unexpected formal rows')


def metadata_transition(db, plan):
    current = {(row['market'], row['code']): row for row in metadata_rows(db,
               plan['identities']+plan['held_metadata'])}
    before = {(row['market'], row['code']): row for row in plan['metadata_before']}
    after = {(row['market'], row['code']): row for row in plan['metadata_after']}
    if set(current)-set(after):
        raise ValueError('Held or unapproved fund metadata appeared')
    for key in after:
        if current.get(key) != before.get(key) and current.get(key) != after[key]:
            raise ValueError('Fund metadata has an unreviewed intermediate/conflicting value')
    return current, before, after


def date_update_sql(changes):
    if not changes or len(changes) > DATE_BATCH:
        raise ValueError('Invalid fund date update batch')
    cases, keys = [], []
    for row in changes:
        market, code = row['market'], row['code']
        stage.key_filter([row])
        old, new = row['current_startDate'], row['proposed_startDate']
        for value in (old, new):
            if type(value) is not int:
                raise ValueError('Invalid fund metadata date type')
            dt.datetime.strptime(str(value), '%Y%m%d')
        if new >= old:
            raise ValueError('Fund date alignment may only move a stale late date earlier')
        cases += ["market='"+market+"' AND code='"+code+"'", 'toInt32('+str(new)+')']
        keys.append("('"+market+"','"+code+"',"+str(old)+')')
    return ('ALTER TABLE hku_base.stock UPDATE startDate=multiIf('+','.join(cases)+',startDate) '
            'WHERE type IN (4,5) AND (market,code,startDate) IN ('+','.join(keys)+') SETTINGS mutations_sync=2')


def apply_metadata(db, plan, attempt):
    current, before, after = metadata_transition(db, plan)
    writes=0
    for row in plan['metadata_candidates']:
        key = row['market'], row['code']
        marker = 'insert-'+row['market']+row['code']
        if current.get(key) == after[key]:
            if marker in attempt['metadata']:
                attempt['metadata'][marker]['state']='EXACT'
                save_attempt(attempt)
            continue
        if key in current or marker in attempt['metadata']:
            raise ValueError('Fund metadata insert is conflicting or uncertain; never resend')
        query_id = 'hikyuu-fund-directory-'+uuid.uuid4().hex
        attempt['metadata'][marker] = dict(query_id=query_id, state='MAYBE')
        save_attempt(attempt)
        execute(db, 'INSERT INTO hku_base.stock ('+','.join(STOCK_FIELDS)+') FORMAT JSONEachRow\n'
                +json.dumps(after[key], ensure_ascii=False), query_id)
        writes+=1
        current, _, _ = metadata_transition(db, plan)
        if current.get(key) != after[key]:
            raise ValueError('New fund metadata exact readback failed')
        attempt['metadata'][marker]['state'] = 'EXACT'
        save_attempt(attempt)
    changes = plan['metadata_date_adjustments']
    for start in range(0, len(changes), DATE_BATCH):
        group = changes[start:start+DATE_BATCH]
        keys = [(row['market'], row['code']) for row in group]
        marker = 'dates-'+str(start)
        if all(current.get(key) == after[key] for key in keys):
            if marker in attempt['metadata']:
                attempt['metadata'][marker]['state']='EXACT'
                save_attempt(attempt)
            continue
        if marker in attempt['metadata'] or any(current.get(key) != before[key] for key in keys):
            raise ValueError('Fund date update is partial/uncertain; inspect its mutation before retry')
        query_id = 'hikyuu-fund-dates-'+uuid.uuid4().hex
        attempt['metadata'][marker] = dict(query_id=query_id, state='MAYBE')
        save_attempt(attempt)
        execute(db, date_update_sql(group), query_id)
        writes+=1
        current, _, _ = metadata_transition(db, plan)
        if any(current.get(key) != after[key] for key in keys):
            raise ValueError('Fund date alignment exact readback failed')
        attempt['metadata'][marker]['state'] = 'EXACT'
        save_attempt(attempt)
    if current != after:
        raise ValueError('Final fund metadata differs from its reviewed after-image')
    return writes


def protected_state(db, imported):
    keys = [(row['market'], row['code']) for row in imported['identities']]
    key_set = set(keys)
    scope_sql = scope(keys)
    signatures = {}
    payload = 'tuple('+','.join(FIELDS)+')'
    for item in imported['periods']:
        signatures[item['name']] = stage.read_rows(
            db, 'SELECT market,count() AS rows,toString(sum(toUInt128(cityHash64('+payload+')))) AS city_sum,'
            'toString(sum(toUInt128(sipHash64('+payload+')))) AS sip_sum FROM hku_data.'
            +item['target_table']+' WHERE (market,code) NOT IN '+scope_sql+' GROUP BY market ORDER BY market')
    other_metadata = [row for row in metadata_rows(db) if (row['market'],row['code']) not in key_set]
    return dict(kline=signatures, other_metadata_sha256=stage.sha256(stage.capture.canonical(other_metadata)),
                watermark=db.rows("SELECT market,lastDate FROM hku_base.market WHERE market IN ('BJ','SH','SZ') ORDER BY market"))


def client_check(db, output, cases, expected):
    client_out = output / 'client-funds'
    client_out.mkdir(mode=0o700)
    import pwd
    user = pwd.getpwnam(CLIENT_USER)
    if not user.pw_uid:
        raise ValueError('Hikyuu licensed client account must not be root')
    os.chown(client_out, user.pw_uid, user.pw_gid)
    payload = dict(host=db.host, port=9000, user=db.auth['usr'], password=db.auth['pwd'],
                   out=str(client_out), cases=cases)
    result = subprocess.run(['sudo','-n','-H','-u',CLIENT_USER,'--',str(PYTHON),'-c',CLIENT_WORKER],
                            input=json.dumps(payload), text=True, capture_output=True, timeout=900)
    log = result.stdout+result.stderr
    if db.auth['pwd']:
        log = log.replace(db.auth['pwd'], '[REDACTED]')
    (output/'client-funds.log').write_text(log, encoding='utf-8')
    if result.returncode:
        raise ValueError('Fund native-client verification failed; see redacted client-funds.log')
    rows = stage.capture.read_json(client_out/'client-rows.json')
    compare_client(expected, rows)
    return len(rows)


def fund_client_cases(plan):
    import numpy as np
    cases, expected = [], {}
    kinds = {(row['market'],row['code']): row['classified_type'] for row in plan['identities']}
    for item in plan['periods']:
        selected = {}
        additional = {}
        new_keys = {(row['market'],row['code']) for row in plan['metadata_candidates']} if item['name']=='DAY' else set()
        for batch in item['batches']:
            if not batch['bytes']:
                continue
            if all((row['market'],kinds[(row['market'],row['code'])]) in selected
                   and ((row['market'],row['code']) not in new_keys or
                        (row['market'],row['code']) in additional) for row in batch['identities']):
                continue
            values = np.fromfile(batch_path(batch['file']), dtype=stage.row_dtype(item['name'], np))
            # First historical record per SH/SZ fund type tests old dates, not just the latest day.
            first_indices = ([0] + list(np.flatnonzero(
                (values['market'][1:] != values['market'][:-1])
                | (values['code'][1:] != values['code'][:-1]))+1)) if len(values) else []
            for index in first_indices:
                row = values[index]
                key = row['market'].decode(), row['code'].decode()
                group = key[0], kinds[key]
                value = dict(zip(FIELDS, (*key, *(int(row[field]) for field in FIELDS[2:]))))
                if key in new_keys and key not in additional:
                    additional[key] = value
                if group not in selected:
                    selected[group] = value
            if len(selected) == 4 and set(additional) == new_keys:
                break
        rows = {(row['market'],row['code'],row['date']):row
                for row in (*selected.values(), *additional.values())}
        expected[item['target_table']] = list(rows.values())
        if not selected:
            raise ValueError('Fund client sample is empty: '+item['name'])
        if set(additional) != new_keys:
            raise ValueError('New fund client DAY evidence is missing')
        for row in rows.values():
            moment = dt.datetime.fromtimestamp(row['date'], ZoneInfo('Asia/Shanghai'))
            end = moment+(dt.timedelta(days=1) if item['name'] in ('DAY','WEEK','MONTH','QUARTER','YEAR')
                          else dt.timedelta(minutes=1))
            cases.append(dict(table=item['target_table'], market=row['market'], code=row['code'],
                              start=int(moment.strftime('%Y%m%d%H%M')), end=int(end.strftime('%Y%m%d%H%M'))))
    return cases, expected


def save_attempt(value):
    stage.capture.durable_json(ROOT / 'publish-attempt.json', value)


def publish(db, run_output):
    print('{"phase":"STAGE_AND_SOURCE_RECHECK"}',flush=True)
    imported, built = fixed_inputs(db)
    plan, proof = prepare(db, imported)
    validate_plan(plan, imported)
    cases, expected = fund_client_cases(plan)
    metadata_transition(db, plan)
    # Fail a licensing/runtime problem before touching formal data or metadata.
    print('{"phase":"CLIENT_AND_PROTECTED_SCOPE_PREFLIGHT"}',flush=True)
    core_out = run_output/'core-client-preflight'
    core_out.mkdir(mode=0o755)
    core_client_verify(db, db.auth, core_out, stage.period_registry(), plan['completed_through'])
    attempt_path = ROOT/'publish-attempt.json'
    attempt = (stage.capture.read_json(attempt_path) if attempt_path.exists() else
               dict(publication_plan_sha256=proof['publication_plan_sha256'], metadata={}, batches={}))
    if attempt['publication_plan_sha256'] != proof['publication_plan_sha256']:
        raise ValueError('Fund publication attempt belongs to another plan')
    if not attempt['batches']:
        for item in plan['periods']:
            existing = stage.read_rows(db, 'SELECT count() AS rows FROM hku_data.'+item['target_table']
                                      +' WHERE (market,code) IN '+stage.key_filter(imported['identities']))
            if existing != [{'rows':0}]:
                raise ValueError('Formal fund rows appeared outside this publication attempt')
    before = protected_state(db, imported)
    if (attempt.get('protected_before') is not None and attempt['protected_before'] != before
            and (attempt['metadata'] or attempt['batches'])):
        raise ValueError('Protected stock/index baseline advanced after a partial publication; review before resume')
    attempt['protected_before'] = before
    save_attempt(attempt)
    metadata_writes=apply_metadata(db, plan, attempt)
    inserted = reused = 0
    for item in plan['periods']:
        for batch in item['batches']:
            marker = item['name']+'/'+batch['file']
            state = batch_state(db, item['target_table'], batch)
            if not stage.may_send(state, marker in attempt['batches']):
                reused += 1
                if marker in attempt['batches']:
                    attempt['batches'][marker]['state']='EXACT'
                    save_attempt(attempt)
                continue
            query_id = 'hikyuu-fund-publish-'+uuid.uuid4().hex
            attempt['batches'][marker] = dict(query_id=query_id, state='MAYBE')
            save_attempt(attempt)
            execute(db, append_sql(item, batch, plan['identities']), query_id)
            inserted += 1
            if batch_state(db, item['target_table'], batch) != 'EXACT':
                raise ValueError('Fund formal batch failed exact readback')
            attempt['batches'][marker]['state'] = 'EXACT'
            save_attempt(attempt)
        print(json.dumps(dict(period=item['name'], live_status='EXACT'), separators=(',',':')), flush=True)
    verify_live(db, plan)
    current, _, wanted = metadata_transition(db, plan)
    if current != wanted:
        raise ValueError('Fund metadata after-image changed during publication')
    print('{"phase":"CLIENT_AND_PROTECTED_SCOPE_FINAL_VERIFICATION"}',flush=True)
    rows = client_check(db, run_output, cases, expected)
    after = protected_state(db, imported)
    if after != before:
        raise ValueError('Protected stock/index payload fingerprints, other metadata or market watermark changed')
    if stage.schema_contract(db, stage.period_registry()) != imported['schema']:
        raise ValueError('Formal table identity or schema changed during fund publication')
    result = dict(status=SUCCESS, source_policy=POLICY, production_writes=True,
                  database_writes_this_run=bool(metadata_writes+inserted),
                  completed_through='2026-10-20', import_plan_sha256=IMPORT_PLAN_SHA256,
                  publication_plan_sha256=proof['publication_plan_sha256'],
                  funds=2159, held_identities=plan['held_metadata'],
                  metadata_added=8, metadata_dates_aligned=1027,
                  inserted_batches=inserted, reused_batches=reused, client_sample_rows=rows,
                  protected_fingerprints_unchanged=True, market_watermark_unchanged=True,
                  live_uuids={row['name']:row['uuid'] for row in imported['schema']['tables']},
                  periods={item['name']:item['market_rowbinary'] for item in plan['periods']},
                  stage_uuids=built['stage_uuids'], report_directory=str(run_output))
    validate_publication(plan, result, imported)
    attempt['status'] = 'COMPLETE'
    attempt['protected_after'] = after
    save_attempt(attempt)
    stage.capture.durable_json(ROOT/'publish.json', result)
    return result


@contextmanager
def publication_locks():
    import fcntl
    SYSTEMD_LOCK.parent.mkdir(parents=True, exist_ok=True)
    DAILY_CONTROL.mkdir(parents=True, exist_ok=True)
    with ExitStack() as stack:
        for path in (SYSTEMD_LOCK, DAILY_CONTROL/'runner.lock', DAILY_CONTROL/'writer.lock', ROOT/'writer.lock'):
            lock = stack.enter_context(path.open('a'))
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        assert_no_unresolved_writes(DAILY_CONTROL)
        yield


def main():
    ROOT.mkdir(parents=True, exist_ok=True)
    output = Path(tempfile.mkdtemp(prefix='publish_run_', dir=ROOT))
    os.chmod(output, 0o755)
    report = dict(status='HIKYUU_FUND_PUBLICATION_STOPPED_REQUIRES_REVIEW', production_writes=False,
                  report_directory=str(output))
    code = 0
    try:
        with publication_locks():
            db = stage.capture.discovery.MinuteDB(stage.capture.discovery.load_auth())
            report = publish(db, output)
    except Exception as exc:
        attempt = ROOT/'publish-attempt.json'
        wrote = False
        if attempt.exists():
            journal = stage.capture.read_json(attempt)
            wrote = bool(journal.get('metadata') or journal.get('batches'))
        report.update(production_writes=None if wrote else False,
                      error_type=type(exc).__name__, error=str(exc)[:1000])
        code = 1
    stage.capture.durable_json(output/'report.json', report)
    keys = ('status','production_writes','database_writes_this_run','completed_through','funds','held_identities',
            'metadata_added','metadata_dates_aligned','client_sample_rows','protected_fingerprints_unchanged',
            'market_watermark_unchanged','error_type','error','report_directory')
    print(json.dumps({key:report[key] for key in keys if key in report},
                     ensure_ascii=False, separators=(',',':')), flush=True)
    return code


if __name__ == '__main__':
    raise SystemExit(main())
