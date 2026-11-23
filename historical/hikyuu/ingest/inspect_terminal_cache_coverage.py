"""Read-only comparison of an entire terminal minute cache file with one ACKed chunk."""
import argparse
import csv
from collections import Counter
from decimal import Decimal
import hashlib
import io
import json
import os
from pathlib import Path
import posixpath
import socket
import stat
import uuid

from historical.hikyuu.ingest.collect_terminal_sample import FIELDS, verify_connection
from historical.hikyuu.ingest.receive_terminal_minute_ack import verify_ack


def rows_map(rows):
    result = {}
    for row in rows:
        stamp = str(row['source_index'])
        if len(stamp) != 14 or not stamp.isdigit() or stamp in result:
            raise ValueError('Invalid or duplicate minute timestamp')
        values = tuple(Decimal(str(row[name])) for name in FIELDS)
        if any(not value.is_finite() for value in values):
            raise ValueError('Invalid minute value')
        result[stamp] = values
    return result


def compare_coverage(source_rows, cached_rows):
    return compare_coverage_many([source_rows], cached_rows)


def compare_coverage_many(acknowledged_chunks, cached_rows):
    source = {}
    for chunk in acknowledged_chunks:
        for key, values in rows_map(chunk).items():
            if key in source and source[key] != values:
                raise ValueError('Conflicting values across acknowledged chunks')
            source[key] = values
    cache = rows_map(cached_rows)
    common = source.keys() & cache.keys()
    changed = sorted(k for k in common if source[k] != cache[k])
    outside = sorted(cache.keys() - source.keys())
    missing = sorted(source.keys() - cache.keys())
    return dict(acked_rows=len(source), cached_rows=len(cache), cached_outside_ack=len(outside),
        same_keys_changed=len(changed), acked_missing_in_cache=len(missing),
        outside_days=dict(sorted(Counter(k[:8] for k in outside).items())),
        outside_examples=outside[:3], changed_examples=changed[:3],
        all_cache_rows_covered=bool(cache) and not outside and not changed)


def file_snapshot(path):
    # Reject links/junctions at every level, including the file itself.
    for entry in (path, *path.parents):
        info = entry.lstat()
        if stat.S_ISLNK(info.st_mode) or getattr(info, 'st_file_attributes', 0) & 0x400:
            raise ValueError('Reparse point in cache path')
    info = path.stat()
    if not stat.S_ISREG(info.st_mode):
        raise ValueError('Cache path is not a regular file')
    h = hashlib.sha256()
    with path.open('rb') as stream:
        for block in iter(lambda: stream.read(1024*1024), b''):
            h.update(block)
    after = path.stat()
    if (info.st_size, info.st_mtime_ns) != (after.st_size, after.st_mtime_ns):
        raise ValueError('Cache file changed during hashing')
    return dict(bytes=info.st_size, mtime_ns=info.st_mtime_ns, sha256=h.hexdigest())


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--terminal', type=Path, required=True)
    parser.add_argument('--manifest', type=Path, required=True)
    parser.add_argument('--upload-receipt', type=Path, required=True)
    parser.add_argument('--upload-evidence', action='store_true')
    args = parser.parse_args()
    if os.name != 'nt' or socket.gethostname().casefold() != 'xuanling07':
        raise ValueError('Run on designated Windows host')
    root = args.terminal.resolve(strict=True)
    manifest = args.manifest.resolve(strict=True)
    upload = args.upload_receipt.resolve(strict=True)
    if upload.parent != manifest.parent:
        raise ValueError('Upload receipt is from another chunk')
    source = json.loads(manifest.read_text(encoding='utf-8'))
    if source.get('code') != '600519.SH':
        raise ValueError('This probe is restricted to the verified 600519 sample')
    upload_data = json.loads(upload.read_text(encoding='utf-8'))
    bundle_hash = upload_data.get('bundle_sha256', '')
    if len(bundle_hash) != 64 or any(c not in '0123456789abcdef' for c in bundle_hash):
        raise ValueError('Invalid bundle hash')
    from historical.qmt_kline.delivery.windows_daily_sftp_cli import config_from_environment, connect_sftp, _redact
    config = config_from_environment(os.environ)
    if posixpath.basename(config.remote_root) != 'qmt_kline':
        raise ValueError('Unexpected SFTP root')
    ack_path = posixpath.join(posixpath.dirname(config.remote_root), 'hikyuu_terminal_acks', bundle_hash+'.json')
    ssh = sftp = api = None
    try:
        ssh, sftp = connect_sftp(config)
        info = sftp.lstat(ack_path)
        if not stat.S_ISREG(info.st_mode) or info.st_size > 65536:
            raise ValueError('Invalid ACK file')
        with sftp.open(ack_path, 'rb') as stream:
            ack_bytes = stream.read(65537)
        ack = verify_ack(manifest, upload, ack_bytes)
        from xtquant import xtdata
        api = xtdata
        connection = verify_connection(api, root)
        data_dir = Path(connection['data_directory']).resolve(strict=True)
        path = data_dir / 'SH' / '60' / '600519.DAT'
        if path.resolve(strict=True).parent != (data_dir / 'SH' / '60').resolve(strict=True):
            raise ValueError('Unexpected cache path')
        before = file_snapshot(path)
        frame = api.get_local_data(FIELDS, ['600519.SH'], period='1m', start_time='', end_time='',
                                   count=-1, dividend_type='none', fill_data=False,
                                   data_dir=str(data_dir)).get('600519.SH')
        if frame is None or not set(FIELDS).issubset(frame.columns):
            raise ValueError('Local cache read unavailable')
        cache_bytes = frame.to_csv(index=True, index_label='source_index').encode('utf-8')
        cached = list(csv.DictReader(io.StringIO(cache_bytes.decode('utf-8-sig'))))
        source_bytes = (manifest.parent/'1m-raw.csv').read_bytes()
        if hashlib.sha256(source_bytes).hexdigest() != source['raw_sha256']:
            raise ValueError('ACKed local source changed during inspection')
        source_rows = list(csv.DictReader(io.StringIO(source_bytes.decode('utf-8-sig'))))
        comparison = compare_coverage(source_rows, cached)
        after = file_snapshot(path)
        report = dict(status='CACHE_COVERAGE_INSPECTED_NO_DELETION', production_writes=False,
            market_data_downloaded=False, cache_deleted=False, code=source['code'],
            cache_path=str(path), file_stable=before == after, file=after,
            bundle_sha256=bundle_hash, ack_verified=ack['status'] == 'ACK_RECEIVED_AND_VERIFIED',
            **comparison,
            limitation='Point-in-time coverage observation; this does not establish safe live deletion.')
        evidence_directory = evidence_hash = None
        if args.upload_evidence:
            from historical.hikyuu.ingest.terminal_minute_cache_bundle import build_cache_bundle
            from historical.hikyuu.ingest.upload_terminal_sample import check_remote
            files = build_cache_bundle(report, cache_bytes)
            evidence_hash = hashlib.sha256(files['bundle.json']).hexdigest()
            parent = posixpath.join(posixpath.dirname(config.remote_root), 'hikyuu_terminal_samples')
            evidence_directory = posixpath.join(parent, 'sample_' + evidence_hash[:24])
            try:
                sftp.lstat(evidence_directory)
            except FileNotFoundError:
                temporary = evidence_directory + '.partial-' + uuid.uuid4().hex
                sftp.mkdir(temporary, mode=0o750)
                for name, data in files.items():
                    with sftp.open(posixpath.join(temporary, name), 'wb') as stream:
                        stream.write(data)
                check_remote(sftp, temporary, files)
                sftp.rename(temporary, evidence_directory)
            check_remote(sftp, evidence_directory, files)
            report.update(evidence_directory=evidence_directory, evidence_sha256=evidence_hash)
        destination = manifest.parent / ('cache-coverage-' + uuid.uuid4().hex + '.json')
        with destination.open('x', encoding='utf-8') as stream:
            json.dump(report, stream, ensure_ascii=False, indent=2)
        print(json.dumps(dict(status=report['status'], cached_rows=report['cached_rows'],
            acked_rows=report['acked_rows'], cached_outside_ack=report['cached_outside_ack'],
            outside_days=report['outside_days'],
            same_keys_changed=report['same_keys_changed'], acked_missing_in_cache=report['acked_missing_in_cache'],
            all_cache_rows_covered=report['all_cache_rows_covered'], file_stable=report['file_stable'],
            cache_deleted=False, evidence_directory=evidence_directory, evidence_sha256=evidence_hash,
            report=str(destination)), ensure_ascii=False), flush=True)
    except Exception as exc:
        raise SystemExit(_redact(type(exc).__name__ + ': ' + str(exc), config)) from None
    finally:
        if api is not None:
            api.disconnect()
        if sftp is not None:
            sftp.close()
        if ssh is not None:
            ssh.close()


if __name__ == '__main__':
    main()
