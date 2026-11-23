"""Prepare and preflight the complete 5-minute index source without DB writes.

One run pins the reviewed HDF5 archive, captures the bounded official TDX tail,
audits the composed source, and checks target/capacity readiness. ClickHouse is
read only; generated manifests and receipts stay under the migration artifacts.
"""
from collections import Counter
from contextlib import redirect_stdout
from datetime import datetime, timezone
import hashlib
import io
import json
import math
import os
from pathlib import Path
import subprocess
import tempfile

from audit_index_archive_inventory import ARCHIVES
from audit_index_min1_composed_source import (
    compose_manifest, exception_index, scan_candidate, write_manifest)
from collect_index_day_source import EXPECTED_IDENTITY_SHA256, source_identity
from collect_index_min1_tdx_tail import (
    SourceDataError, archive_last_prices, capture_identity)
from import_first_daily_batch import durable_json
from import_first_minute_day import MinuteDB
from prepare_index_minute_archive_manifest import (
    CONFIG, run as prepare_archive_manifest, target_state)
from probe_index_kline_feasibility import HOST, MODULE_SHA256, PORT
from probe_qmt_920680 import READER
from test_qmt_isolated import BASE, PYTHON


PERIOD = '5MIN'
CATEGORY = 0
ARCHIVE_ROWS = 16416731
ARCHIVE_IDENTITIES = 565
MISSING_IDENTITIES = 10
ARCHIVE_EXCEPTION_ROWS = 205
STAGE_TABLE = 'index_min5_stage_20261016'
CONTROL = BASE / 'index_min5_source_preflight'
ALLOWED_TAIL_STATUSES = {
    'TAIL_BARS', 'NO_NEWER_BARS', 'SOURCE_EMPTY',
    'RETAINED_BARS_WITHOUT_ARCHIVE'}


def sha256_file(path):
    digest = hashlib.sha256()
    with Path(path).open('rb') as stream:
        for chunk in iter(lambda: stream.read(1024 * 1024), b''):
            digest.update(chunk)
    return digest.hexdigest()


def load_archive_snapshot(directory):
    directory = Path(directory)
    report = json.loads((directory / 'report.json').read_text(encoding='utf-8'))
    manifest_raw = (directory / 'manifest.jsonl').read_bytes()
    exceptions_raw = (directory / 'exceptions.jsonl').read_bytes()
    expected = CONFIG[PERIOD]
    if (report.get('status') != 'INDEX_5MIN_ARCHIVE_MANIFEST_VERIFIED_NO_WRITES'
            or report.get('production_writes') is not False
            or report.get('period') != PERIOD
            or report.get('identity_sha256') != EXPECTED_IDENTITY_SHA256
            or int(report.get('source_identities', -1)) != ARCHIVE_IDENTITIES
            or int(report.get('missing_identities', -1)) != MISSING_IDENTITIES
            or int(report.get('source_rows', -1)) != ARCHIVE_ROWS
            or int(report.get('exception_rows', -1)) != ARCHIVE_EXCEPTION_ROWS
            or int(report.get('target_rows', -1)) != 0
            or report.get('target_table') != expected['table']
            or report.get('manifest_sha256') != hashlib.sha256(manifest_raw).hexdigest()
            or report.get('exceptions_sha256')
            != hashlib.sha256(exceptions_raw).hexdigest()):
        raise ValueError('Generated 5-minute archive snapshot failed validation')
    rows = [json.loads(line) for line in manifest_raw.splitlines()]
    identities = [(row.get('market'), row.get('code')) for row in rows]
    if (len(rows) != 575 or identities != sorted(set(identities))
            or Counter(row.get('status') for row in rows)
            != Counter(SCANNED=ARCHIVE_IDENTITIES,
                       NODE_MISSING=MISSING_IDENTITIES)
            or sum(int(row.get('rows', -1)) for row in rows) != ARCHIVE_ROWS
            or sum(int(row.get('exception_rows', -1)) for row in rows)
            != ARCHIVE_EXCEPTION_ROWS):
        raise ValueError('Generated 5-minute archive manifest changed')
    return ({(row['market'], row['code']): row for row in rows}, report,
            hashlib.sha256(manifest_raw).hexdigest(),
            hashlib.sha256(exceptions_raw).hexdigest())


def write_jsonl(path, rows):
    digest = hashlib.sha256()
    with Path(path).open('wb') as stream:
        for row in rows:
            data = (json.dumps(row, separators=(',', ':')) + '\n').encode()
            stream.write(data)
            digest.update(data)
        stream.flush()
        os.fsync(stream.fileno())
    return digest.hexdigest()


def storage_capacity(db, source_rows):
    parts = db.rows(
        "SELECT sum(rows) AS rows,sum(bytes_on_disk) AS bytes "
        "FROM system.parts WHERE database='hku_data' AND `table`='min5_k' AND active")
    disks = db.rows(
        'SELECT name,free_space,total_space FROM system.disks ORDER BY name')
    if len(parts) != 1 or not disks:
        raise ValueError('5-minute storage metadata unavailable')
    rows, size = int(parts[0]['rows']), int(parts[0]['bytes'])
    default = [row for row in disks if row['name'] == 'default']
    if rows <= 0 or size <= 0 or len(default) != 1:
        raise ValueError('5-minute storage ratio or default disk unavailable')
    one_copy = math.ceil(source_rows * (size / rows) * 1.25)
    peak = one_copy * 2
    free = int(default[0]['free_space'])
    return dict(estimated_one_copy_bytes=one_copy,
                estimated_peak_bytes=peak,
                default_disk_free_bytes=free,
                capacity_headroom_bytes=free - peak)


def validate_tail_receipts(details, keys, request_count, expected_identities=575):
    identities = [(row.get('market'), row.get('code')) for row in details]
    unexpected = [row for row in details
                  if row.get('status') not in ALLOWED_TAIL_STATUSES]
    if (len(details) != expected_identities or identities != keys
            or sum(int(row.get('requests', -1)) for row in details)
            != request_count
            or any(row.get('error') is not None for row in details)
            or unexpected):
        raise ValueError('5-minute TDX receipts failed exact validation')


def console(report):
    names = (
        'status', 'production_writes', 'archive_rows', 'tail_rows',
        'tail_rows_by_market', 'source_rows', 'source_rows_by_market',
        'coverage', 'source_statuses', 'source_errors',
        'combined_ohlc_exception_rows',
        'tail_candidate_sha256', 'tail_exceptions_sha256',
        'composed_manifest_sha256', 'live_rows', 'stage_table_exists',
        'estimated_peak_bytes', 'capacity_headroom_bytes', 'report_directory')
    output = {name: report[name] for name in names if name in report}
    if report.get('gap_examples'):
        output['gap_examples'] = report['gap_examples'][:3]
    if report.get('error_examples'):
        output['error_examples'] = report['error_examples'][:3]
    if 'error' in report:
        output['error'] = report['error']
    print(json.dumps(output, ensure_ascii=False, indent=2), flush=True)


def run():
    import h5py
    from hikyuu import Datetime
    from pytdx.hq import TdxHq_API

    CONTROL.mkdir(parents=True, exist_ok=True)
    out = Path(tempfile.mkdtemp(prefix='run_', dir=CONTROL))
    os.chmod(out, 0o755)
    report = dict(status='STARTED', production_writes=False,
                  report_directory=str(out))
    try:
        archive_log = io.StringIO()
        with redirect_stdout(archive_log):
            archive_report = prepare_archive_manifest(PERIOD)
        (out / 'archive-step.log').write_text(
            archive_log.getvalue(), encoding='utf-8')
        archive_directory = Path(archive_report['report_directory'])
        archive, _, archive_sha, archive_exceptions_sha = load_archive_snapshot(
            archive_directory)

        package = Path(PYTHON).parent.parent / 'lib/python3.12/site-packages/hikyuu/data'
        module_hash = hashlib.sha256(
            (package / 'pytdx_to_clickhouse.py').read_bytes()).hexdigest()
        if module_hash != MODULE_SHA256:
            raise ValueError('Installed Hikyuu official index importer changed')
        auth = json.loads(subprocess.check_output(
            ['sudo', '-n', 'python3', '-c', READER], text=True))
        db = MinuteDB(auth)
        keys, identity_hash = source_identity(db)
        if (identity_hash != EXPECTED_IDENTITY_SHA256
                or keys != list(archive)):
            raise ValueError('Live index identity scope differs from 5-minute archive')
        initial_target = target_state(db, PERIOD, keys)
        if initial_target['rows'] or initial_target['identities']:
            raise ValueError('Live 5-minute index target scope is no longer empty')

        api = TdxHq_API()
        if not api.connect(HOST, PORT, time_out=10):
            raise ConnectionError('Official TDX endpoint unavailable')
        details, errors, candidates, source_exceptions = [], [], [], []
        statuses, rows_by_market = Counter(), Counter()
        request_count = overlap_count = 0
        try:
            for market in ('BJ', 'SH', 'SZ'):
                path = (ARCHIVES / 'merge_fixed_5min'
                        / (market.lower() + '_5min.h5'))
                if not path.is_file():
                    raise FileNotFoundError(path)
                with h5py.File(path, 'r') as handle:
                    for identity_market, code in keys:
                        if identity_market != market:
                            continue
                        item = archive[(market, code)]
                        try:
                            prices = archive_last_prices(
                                handle, market, code, item)
                            rows, status, requests, overlap, exceptions = capture_identity(
                                api, market, code, item['last'], prices, Datetime,
                                category=CATEGORY)
                            error = None
                        except ConnectionError:
                            raise
                        except SourceDataError as exc:
                            rows, status, requests, overlap, exceptions = (
                                [], 'SOURCE_ERROR', exc.requests, False, [])
                            error = str(exc)[:250]
                        except Exception as exc:
                            rows, status, requests, overlap, exceptions = (
                                [], 'SOURCE_ERROR', 0, False, [])
                            error = str(exc)[:250]
                        request_count += requests
                        overlap_count += bool(overlap)
                        statuses[status] += 1
                        rows_by_market[market] += len(rows)
                        detail = dict(
                            market=market, code=code,
                            archive_status=item['status'], archive_last=item['last'],
                            status=status, requests=requests, rows=len(rows),
                            first=rows[0]['date'] if rows else None,
                            last=rows[-1]['date'] if rows else None,
                            overlap_verified=bool(overlap),
                            ohlc_exception_rows=len(exceptions), error=error)
                        details.append(detail)
                        candidates.extend(rows)
                        source_exceptions.extend(exceptions)
                        if error:
                            errors.append(detail)
        finally:
            api.disconnect()

        candidate_sha = write_jsonl(out / 'candidate.jsonl', candidates)
        details_sha = write_jsonl(out / 'per-index.jsonl', details)
        source_exceptions.sort(
            key=lambda row: (row['market'], row['code'], row['datetime']))
        tail_exceptions_sha = write_jsonl(
            out / 'ohlc-exceptions.jsonl', source_exceptions)
        tail_rows = len(candidates)
        tail_clocks = Counter(
            f"{row['datetime'] % 10000:04d}" for row in source_exceptions)
        common = dict(
            archive_rows=ARCHIVE_ROWS, tail_rows=tail_rows,
            tail_rows_by_market=dict(sorted(rows_by_market.items())),
            source_statuses=dict(sorted(statuses.items())),
            source_requests=request_count, source_errors=len(errors),
            archive_ohlc_exception_rows=ARCHIVE_EXCEPTION_ROWS,
            tail_ohlc_exception_rows=len(source_exceptions),
            archive_manifest_sha256=archive_sha,
            archive_exceptions_sha256=archive_exceptions_sha,
            tail_candidate_sha256=candidate_sha,
            tail_exceptions_sha256=tail_exceptions_sha,
            tail_details_sha256=details_sha,
            overlap_verified_identities=overlap_count,
            tail_ohlc_by_clock=dict(sorted(tail_clocks.items())),
            captured_at_utc=datetime.now(timezone.utc).isoformat(),
            tdx_host=HOST, tdx_port=PORT,
            official_module_sha256=module_hash,
            identity_sha256=identity_hash,
            error_examples=[{name: row[name] for name in
                             ('market', 'code', 'error')} for row in errors[:3]],
            archive_directory=str(archive_directory))
        report.update(**common)
        if set(tail_clocks) - {'1500'}:
            raise ValueError('5-minute TDX OHLC exception outside 15:00')
        if errors:
            report['status'] = (
                'INDEX_5MIN_SOURCE_PREPARATION_INCOMPLETE_NO_DATABASE_WRITES')
            return report

        validate_tail_receipts(details, keys, request_count)
        if sha256_file(out / 'candidate.jsonl') != candidate_sha:
            raise ValueError('5-minute TDX candidate changed after capture')
        indexed_exceptions, exception_counts = exception_index(
            source_exceptions, Datetime)
        scanned_rows, counts, first, last = scan_candidate(
            out / 'candidate.jsonl', archive, indexed_exceptions, Datetime)
        if scanned_rows != tail_rows:
            raise ValueError('5-minute TDX candidate row count changed')
        manifest, coverage, archive_rows, composed_tail_rows, combined_exceptions = (
            compose_manifest(archive, details, counts, first, last,
                             exception_counts))
        if (len(manifest) != 575 or archive_rows != ARCHIVE_ROWS
                or composed_tail_rows != tail_rows
                or combined_exceptions
                != ARCHIVE_EXCEPTION_ROWS + len(source_exceptions)
                or sum(coverage.values()) != 575):
            raise ValueError('Composed 5-minute source totals changed')
        manifest_sha = write_manifest(out / 'manifest.jsonl', manifest)
        source_rows_by_market = {
            market: sum(int(row['archive_rows']) + int(row['tail_rows'])
                        for row in manifest if row['market'] == market)
            for market in ('BJ', 'SH', 'SZ')}
        source_rows = sum(source_rows_by_market.values())
        final_target = target_state(db, PERIOD, keys)
        if final_target['rows'] or final_target['identities']:
            raise ValueError('Live 5-minute target changed during source preparation')
        stage = db.rows(
            "SELECT count() AS n FROM system.tables WHERE database='hku_data' "
            "AND name='" + STAGE_TABLE + "'")
        if len(stage) != 1 or int(stage[0]['n']):
            raise ValueError('5-minute staging table already exists')
        capacity = storage_capacity(db, source_rows)
        if capacity['capacity_headroom_bytes'] <= 0:
            raise ValueError('Insufficient disk headroom for 5-minute stage and live copy')
        gaps = [row for row in manifest if row['coverage'] != 'COMPOSED']
        report.update(
            status='INDEX_5MIN_SOURCE_AND_IMPORT_PREFLIGHT_VERIFIED_NO_WRITES',
            source_rows=source_rows,
            source_rows_by_market=source_rows_by_market,
            coverage=dict(sorted(coverage.items())),
            combined_ohlc_exception_rows=combined_exceptions,
            composed_manifest_sha256=manifest_sha,
            live_rows=final_target['rows'], stage_table_exists=False,
            gap_examples=[{name: row[name] for name in
                           ('market', 'code', 'coverage', 'archive_last',
                            'tail_status')} for row in gaps[:3]],
            **capacity)
        return report
    except Exception as exc:
        report.update(status='INDEX_5MIN_SOURCE_PREFLIGHT_STOPPED',
                      error=str(exc)[:500])
        return report
    finally:
        durable_json(out / 'report.json', report)
        console(report)


def main():
    report = run()
    if report['status'] != 'INDEX_5MIN_SOURCE_AND_IMPORT_PREFLIGHT_VERIFIED_NO_WRITES':
        raise SystemExit(1)


if __name__ == '__main__':
    main()
