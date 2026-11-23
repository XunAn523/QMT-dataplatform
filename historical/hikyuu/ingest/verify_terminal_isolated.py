"""Linux-only sample roundtrip in disposable ClickHouse; production SELECT only."""
import argparse
import contextlib
import csv
from datetime import datetime, timedelta
import hashlib
import io
import json
import os
from pathlib import Path
import re
import secrets
import subprocess
import sys
import tempfile
import time

from historical.hikyuu.ingest.prepare_terminal_sample import TABLES, convert


def load_bundle(folder, expected_hash):
    manifest_bytes = (folder / 'bundle.json').read_bytes()
    if hashlib.sha256(manifest_bytes).hexdigest() != expected_hash:
        raise ValueError('Transfer manifest hash mismatch')
    bundle = json.loads(manifest_bytes)
    schema_tables = {'hikyuu-terminal-sample-v1': TABLES,
                     'hikyuu-terminal-minute-sample-v1': {'1m': 'min_k'}}
    tables = schema_tables.get(bundle.get('schema'))
    if tables is None:
        raise ValueError('Unexpected transfer schema')
    expected_names = {'source-manifest.json', 'candidate-report.json'}
    expected_names.update(p + '-raw.csv' for p in tables)
    expected_names.update(t + '-candidate.jsonl' for t in tables.values())
    if set(bundle['files']) != expected_names:
        raise ValueError('Unexpected transfer inventory')
    files = {}
    for name, meta in bundle['files'].items():
        path = folder / name
        if path.is_symlink() or not path.is_file() or path.stat().st_size > 20 * 1024 * 1024:
            raise ValueError('Invalid sample file')
        data = path.read_bytes()
        if len(data) != meta['bytes'] or hashlib.sha256(data).hexdigest() != meta['sha256']:
            raise ValueError('Transferred file changed: ' + name)
        files[name] = data
    source, report = (json.loads(files[n]) for n in ('source-manifest.json', 'candidate-report.json'))
    if (source['status'] != 'SAMPLE_COLLECTED_NOT_ACCEPTED'
            or report['status'] != 'PROVISIONAL_CANDIDATES_NOT_IMPORT_APPROVED'
            or source['code'] != bundle['code'] or source['day'] != bundle['day']
            or report['source_manifest_sha256'] != hashlib.sha256(files['source-manifest.json']).hexdigest()):
        raise ValueError('Invalid source/report binding')
    expected = {}
    for period, table in tables.items():
        raw = list(csv.DictReader(io.StringIO(files[period + '-raw.csv'].decode('utf-8-sig'))))
        rows = [json.loads(line) for line in files[table + '-candidate.jsonl'].splitlines()]
        recomputed = [convert(row, bundle['code'], period, bundle['day'])[0] for row in raw]
        if not rows or len(rows) > 1000 or rows != recomputed:
            raise ValueError('Candidate does not equal source conversion')
        keys = [(r['market'], r['code'], r['date']) for r in rows]
        if keys != sorted(set(keys)):
            raise ValueError('Duplicate/unordered candidate keys')
        if period == '1d' and len(rows) != 1:
            raise ValueError('Expected one daily bar')
        expected[table] = rows
    return bundle, expected


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--sample', type=Path, required=True)
    parser.add_argument('--bundle-sha256', required=True)
    parser.add_argument('--adjustment', action='store_true')
    parser.add_argument('--chunk', action='store_true', help='bounded multi-day minute-only chunk')
    parser.add_argument('--index-volume-trial', action='store_true',
                        help='isolated trial for three reviewed index symbols only')
    parser.add_argument('--weight-sensitivity', action='store_true')
    parser.add_argument('--reform', choices=('guanggang', 'langqi'))
    args = parser.parse_args()
    if args.index_volume_trial and (args.chunk or args.adjustment or args.weight_sensitivity or args.reform):
        parser.error('--index-volume-trial cannot combine with other trial modes')
    if args.chunk and (args.adjustment or args.weight_sensitivity or args.reform):
        parser.error('--chunk cannot combine with adjustment probes')
    if args.weight_sensitivity and not args.adjustment:
        parser.error('--weight-sensitivity requires --adjustment')
    if args.reform and (not args.adjustment or args.weight_sensitivity):
        parser.error('--reform requires --adjustment and cannot combine with --weight-sensitivity')
    if os.name != 'posix' or os.geteuid() != 0:
        raise RuntimeError('Run on Linux via sudo python3; client runs as xuanling')
    import pwd
    if args.adjustment:
        from historical.hikyuu.ingest.terminal_adjustment_check import load_adjustment, compare_adjustments
        if args.reform:
            from historical.hikyuu.ingest.verify_reform_patch import load_reform
            bundle, expected, adjustment_frames = load_reform(args.sample.resolve(strict=True), args.bundle_sha256, args.reform)
        else:
            bundle, expected, adjustment_frames = load_adjustment(args.sample.resolve(strict=True), args.bundle_sha256)
        if args.weight_sensitivity and bundle.get('full_history'):
            raise ValueError('Use the bounded July 2020 sample for sensitivity experiments')
    elif args.chunk:
        from historical.hikyuu.ingest.terminal_minute_chunk_bundle import load_chunk
        bundle, _, rows = load_chunk(args.sample.resolve(strict=True), args.bundle_sha256)
        if not rows:
            raise ValueError('Empty source cannot pass minute data readback')
        bundle['day'] = bundle['start']
        expected = {'min_k': rows}
    else:
        bundle, expected = load_bundle(args.sample.resolve(strict=True), args.bundle_sha256)
    if args.index_volume_trial:
        from historical.hikyuu.ingest.index_volume_units import normalized_index_minute
        expected = {'min_k': normalized_index_minute(bundle['code'], expected['min_k'])}
    repo = Path(__file__).resolve().parents[3]
    sys.path.insert(0, str(repo / 'historical/hikyuu/migration'))
    from hikyuu_clickhouse_auth import load_auth
    from test_qmt_isolated import (
        Connection, TABLES as SCHEMA_TABLES, WORKER, compare_client, docker,
        scratch_pool_mount, save_container_diagnostics,
    )
    client_python = repo / 'artifacts/historical/hikyuu/migration_20240307/client_probe_v9g20tez/venv/bin/python'
    if not client_python.is_file():
        raise RuntimeError('Known Hikyuu client environment missing')
    owner = pwd.getpwnam('xuanling')
    base = repo / 'artifacts/historical/hikyuu/terminal_acceptance'
    base.mkdir(parents=True, exist_ok=True)
    out = Path(tempfile.mkdtemp(prefix='roundtrip_', dir=base))
    os.chown(out, owner.pw_uid, owner.pw_gid)
    auth = load_auth()
    production = Connection(auth['url'], auth['usr'], auth['pwd'], True)
    password = secrets.token_hex(24)
    name = 'hikyuu-terminal-probe-' + secrets.token_hex(6)
    envfile, cidfile = out / 'scratch.env', out / 'container.id'
    cid = None
    result = {'status': 'STARTED', 'production_writes': False,
              'bundle_sha256': args.bundle_sha256, 'report_directory': str(out),
              'limitations': 'Single stock-day NO_RECOVER only; scratch storage policy/settings differ. No corporate-action, replacement or bulk acceptance.'}
    if args.adjustment:
        result['limitations'] = 'Local cash-event mechanics probe only. Full historical bars/adjustment anchor, other action types and production acceptance remain unverified.'
        if bundle.get('full_history'):
            result['limitations'] = 'Single-stock history comparison only; trading-date completeness, corporate-action differences and production acceptance remain subject to review.'
    try:
        image = docker('inspect', 'quant-clickhouse', '--format', '{{.Image}}')
        if not re.fullmatch(r'sha256:[0-9a-f]{64}', image):
            raise RuntimeError('Unexpected production image identity')
        result['image'] = image
        with os.fdopen(os.open(envfile, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600), 'w') as stream:
            stream.write('CLICKHOUSE_USER=probe\nCLICKHOUSE_PASSWORD=' + password + '\nCLICKHOUSE_DEFAULT_ACCESS_MANAGEMENT=1\nTZ=Asia/Shanghai\n')
        print('Starting isolated container: 2 CPUs / 4 GiB; no production data mounts', flush=True)
        docker('run', '-d', '--pull=never', '--name', name, '--cidfile', str(cidfile),
               '--label', 'hikyuu-terminal-probe=true', '--cpus=2', '--memory=4g',
               '--memory-swap=4g', '--pids-limit=512', '--log-opt', 'max-size=10m',
               '--log-opt', 'max-file=1', '--env-file', str(envfile), *scratch_pool_mount(out),
               '-p', '127.0.0.1::8123', '-p', '127.0.0.1::9000', image)
        cid = cidfile.read_text().strip()
        envfile.unlink()
        ports = json.loads(docker('inspect', cid, '--format', '{{json .NetworkSettings.Ports}}'))
        selected = {}
        for key in ('8123/tcp', '9000/tcp'):
            bindings = ports[key]
            if len(bindings) != 1 or bindings[0]['HostIp'] != '127.0.0.1':
                raise RuntimeError('Scratch port not loopback-only')
            selected[key] = int(bindings[0]['HostPort'])
            if selected[key] in (8123, 9000):
                raise RuntimeError('Scratch port overlaps production')
        scratch = Connection('http://127.0.0.1:' + str(selected['8123/tcp']), 'probe', password, False)
        for attempt in range(30):
            try:
                server = scratch.rows('SELECT version() AS version, timezone() AS timezone')[0]
                break
            except (OSError, ValueError):
                if attempt == 29:
                    raise
                time.sleep(1)
        if server['timezone'] != 'Asia/Shanghai':
            raise RuntimeError('Scratch timezone mismatch')
        result['server'] = server
        schema = production.rows("SELECT database,table,name,type,position FROM system.columns WHERE database IN ('hku_base','hku_data') ORDER BY database,table,position")
        layouts = {r['name']: r for r in production.rows("SELECT name,engine,partition_key,sorting_key FROM system.tables WHERE database='hku_data'")}
        (out / 'source-schema.json').write_text(json.dumps({'columns': schema, 'layouts': layouts}, indent=2))
        for database, tables in SCHEMA_TABLES.items():
            scratch.query('CREATE DATABASE ' + database + ' ENGINE=Atomic')
            for table in tables:
                columns = [c for c in schema if c['database'] == database and c['table'] == table]
                if not columns or any(not re.fullmatch(r'[A-Za-z_][A-Za-z_0-9]*', c['name']) for c in columns):
                    raise RuntimeError('Missing/unexpected schema: ' + table)
                engine = 'Memory'
                if table in expected:
                    layout = layouts[table]
                    if layout['engine'] != 'MergeTree':
                        raise RuntimeError('Unexpected production engine')
                    expressions = [layout['partition_key'], layout['sorting_key']]
                    if any(not re.fullmatch(r'[A-Za-z0-9_(), %+*/.\-]+', expression) for expression in expressions):
                        raise RuntimeError('Review production key expression')
                    engine = 'MergeTree PARTITION BY ' + expressions[0] + ' ORDER BY (' + expressions[1] + ')'
                definition = ','.join('`' + c['name'] + '` ' + c['type'] for c in columns)
                scratch.query('CREATE TABLE ' + database + '.' + table + ' (' + definition + ') ENGINE=' + engine)
        code, market = bundle['code'].split('.')
        for table in ('version', 'market', 'stock', 'stocktypeinfo', 'coderuletype', 'holiday', 'historyfinancefield'):
            predicate = " WHERE market='" + market + "' AND code='" + code + "'" if table == 'stock' else ''
            data = production.query('SELECT * FROM hku_base.' + table + predicate + ' LIMIT 10001 FORMAT JSONEachRow')
            if len(data.splitlines()) > 10000:
                raise RuntimeError('Reference data exceeds sample limit')
            if args.index_volume_trial and table == 'stock':
                stock_rows = [json.loads(line) for line in data.splitlines() if line.strip()]
                if len(stock_rows) != 1 or int(stock_rows[0]['type']) != 2:
                    raise RuntimeError('Index trial requires one official type-2 identity')
            if data.strip():
                scratch.query('INSERT INTO hku_base.' + table + ' FORMAT JSONEachRow\n' + data)
        for table, rows in expected.items():
            scratch.query('INSERT INTO hku_data.' + table + ' FORMAT JSONEachRow\n' + '\n'.join(json.dumps(r) for r in rows))
            actual = scratch.rows('SELECT market,code,toUnixTimestamp(date) AS date,open,high,low,close,amount,volume FROM hku_data.' + table + ' ORDER BY market,code,date')
            for row in actual:
                for key in ('date', 'open', 'high', 'low', 'close', 'amount', 'volume'):
                    row[key] = int(row[key])
            if actual != rows:
                raise RuntimeError('SQL roundtrip mismatch: ' + table)
        if args.adjustment:
            weights = production.rows("SELECT * FROM hku_base.stkweight WHERE market='" + market + "' AND code='" + code + "' ORDER BY date")
            dates = [int(r['date']) for r in weights]
            if not weights or len(weights) > 1000 or len(dates) != len(set(dates)):
                raise RuntimeError('Invalid weight inventory')
            scratch.query('INSERT INTO hku_base.stkweight FORMAT JSONEachRow\n' + '\n'.join(json.dumps(r) for r in weights))
            (out / 'source-weights.json').write_text(json.dumps(weights, indent=2))
        print('SQL roundtrip passed; reading with Hikyuu as xuanling', flush=True)
        day = datetime.strptime(bundle['day'], '%Y%m%d')
        last_day = datetime.strptime(bundle['end'], '%Y%m%d') if args.chunk else day
        payload = {'port': selected['9000/tcp'], 'password': password, 'out': str(out),
                   'symbols': [[market, code]], 'tables': list(expected),
                   'start': int(day.strftime('%Y%m%d') + '0000'),
                   'end': int((last_day + timedelta(days=1)).strftime('%Y%m%d') + '0000')}
        worker_code = WORKER
        if args.reform:
            payload['adjustment_end'] = int((datetime.strptime(bundle['last_day'], '%Y%m%d') + timedelta(days=1)).strftime('%Y%m%d') + '0000')
        if args.adjustment:
            from historical.hikyuu.ingest.terminal_adjustment_check import WORKER as adjustment_worker
            worker_code = adjustment_worker
        worker = subprocess.run(['sudo', '-n', '-H', '-u', 'xuanling', str(client_python), '-c', worker_code],
                                input=json.dumps(payload), capture_output=True, text=True, timeout=180)
        log = (worker.stdout + worker.stderr).replace(password, '[REDACTED]').replace(auth['pwd'], '[REDACTED]')
        (out / 'client.log').write_text(log)
        if worker.returncode:
            print('\n'.join(log.splitlines()[-8:]), flush=True)
            raise RuntimeError('Hikyuu client failed; see client.log')
        actual = json.loads((out / 'client-rows.json').read_text())
        compare_client(expected, [r for r in actual if r['mode'] == 'none'] if args.adjustment else actual)
        result.update(status='SAMPLE_NO_RECOVER_ROUNDTRIP_PASSED', rows=len(actual),
                      rows_by_table={t: len(rows) for t, rows in expected.items()})
        if args.chunk:
            result['status'] = 'CHUNK_NO_RECOVER_ROUNDTRIP_PASSED'
            result['limitations'] = 'Single bounded stock chunk; not bulk, cache-cleanup or replacement acceptance.'
        if args.index_volume_trial:
            result['status'] = 'INDEX_VOLUME_UNIT_TRIAL_PASSED'
            result['index_volume_divisor'] = 100
            result['source_bundle_preserved'] = True
            result['limitations'] = 'Three index identities only; a candidate unit mapping, not universal source-unit proof or production acceptance.'
        if args.adjustment and not args.reform:
            result['adjustment'] = compare_adjustments(adjustment_frames, actual, weights)
            result['status'] = 'ADJUSTMENT_PROBE_RECORDED_NOT_ACCEPTED'
            for mode, detail in result['adjustment']['modes'].items():
                print('ADJUSTMENT ' + mode + ': ' + json.dumps(detail), flush=True)
            if bundle.get('full_history'):
                from historical.hikyuu.ingest.terminal_adjustment_check import compare_history
                result['history_comparison'] = compare_history(adjustment_frames, actual)
                result['status'] = 'HISTORY_ADJUSTMENT_RECORDED_NOT_ACCEPTED'
                for mode, detail in result['history_comparison'].items():
                    print('HISTORY ' + mode + ': ' + json.dumps(detail), flush=True)
        if args.reform:
            from historical.hikyuu.ingest.verify_reform_patch import rehearse
            result['reform'] = rehearse(scratch, payload, client_python, out, owner, weights,
                                       adjustment_frames, actual, bundle, expected, compare_client)
            result['status'] = 'REFORM_PATCH_REHEARSED' if result['reform']['patched_event_matches'] else 'REFORM_PATCH_MISMATCH'
            result['limitations'] = 'Two approved identities only; event-baseline comparison, not full-history equivalence. Production weights unchanged; other suogu records remain unclassified.'
        if args.weight_sensitivity:
            from historical.hikyuu.ingest.probe_weight_sensitivity import run as probe_sensitivity
            result['sensitivity'] = probe_sensitivity(scratch, payload, client_python, out, owner, expected, compare_client)
            result['status'] = 'WEIGHT_SENSITIVITY_RECORDED_NOT_ACCEPTED'
            result['limitations'] = 'Synthetic weight-field experiments on sample bars; not a reconstruction of actual share reform or acceptance of anomalous records.'
    except Exception as exc:
        result.update(status='FAILED', error=str(exc).replace(password, '[REDACTED]').replace(auth['pwd'], '[REDACTED]'))
        raise RuntimeError(result['error']) from None
    finally:
        envfile.unlink(missing_ok=True)
        if cid is None and cidfile.exists():
            cid = cidfile.read_text().strip()
        if cid and re.fullmatch(r'[0-9a-f]{64}', cid):
            if result['status'] == 'FAILED':
                with (out / 'diagnostics-summary.log').open('w') as diagnostics_log:
                    with contextlib.redirect_stdout(diagnostics_log):
                        result['container_diagnostics'] = save_container_diagnostics(cid, out, [password, auth['pwd']])
            try:
                docker('rm', '-f', '-v', cid)
                result['scratch_removed'] = True
            except Exception:
                result['scratch_removed'] = False
        (out / 'report.json').write_text(json.dumps(result, indent=2))
        compact = {key: result[key] for key in ('status', 'production_writes', 'rows',
                   'rows_by_table', 'scratch_removed', 'error') if key in result}
        print(json.dumps(compact), flush=True)
        print('REPORT: ' + str(out / 'report.json'), flush=True)


if __name__ == '__main__':
    main()
