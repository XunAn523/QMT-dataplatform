"""Receipt for one stable cache snapshot fully matched to official minute rows."""
import json
import os
from pathlib import Path
import re
import uuid

from historical.hikyuu.ingest.terminal_minute_ack import digest


def make_ack(snapshot_hash, snapshot, result):
    file = snapshot.get('file', {})
    months = result.get('months', [])
    if (not re.fullmatch(r'[0-9a-f]{64}', snapshot_hash)
            or snapshot.get('status') != 'CACHE_COVERAGE_INSPECTED_NO_DELETION'
            or snapshot.get('file_stable') is not True or snapshot.get('ack_verified') is not True
            or snapshot.get('cache_deleted') is not False
            or not result.get('all_match') or result.get('missing') or result.get('conflicts')
            or result.get('encoding_losses') or result.get('cached_rows') != snapshot.get('cached_rows')
            or type(result.get('cached_rows')) is not int or result['cached_rows'] <= 0
            or not isinstance(months, list) or not months
            or any(type(m.get('cache_rows')) is not int or type(m.get('identical_rows')) is not int
                   or m['cache_rows'] != m['identical_rows'] or m.get('missing_rows') != 0
                   or m.get('conflicting_rows') != 0 for m in months)
            or sum(m['cache_rows'] for m in months) != result['cached_rows']
            or not re.fullmatch(r'[0-9a-f]{64}', str(file.get('sha256', '')))
            or type(file.get('bytes')) is not int or file['bytes'] <= 0
            or type(file.get('mtime_ns')) is not int):
        raise ValueError('Full stable, lossless cache comparison required')
    body = dict(schema='hikyuu-terminal-cache-coverage-v1', status='CACHE_ROWS_VERIFIED',
        snapshot_sha256=snapshot_hash, code=snapshot['code'], cache_file=file,
        cache_path=snapshot['cache_path'], rows=result['cached_rows'],
        target_table_uuid=result['target_table_uuid'], production_writes=False)
    return dict(data=body, sha256=digest(body))


def validate_ack(envelope, snapshot_hash, code):
    body = envelope.get('data')
    if (not isinstance(body, dict) or envelope.get('sha256') != digest(body)
            or body.get('schema') != 'hikyuu-terminal-cache-coverage-v1'
            or body.get('status') != 'CACHE_ROWS_VERIFIED'
            or body.get('snapshot_sha256') != snapshot_hash or body.get('code') != code
            or body.get('production_writes') is not False):
        raise ValueError('Cache coverage ACK does not match')
    return body


def write_ack(directory, ack):
    directory = Path(directory)
    directory.mkdir(parents=True, exist_ok=True, mode=0o755)
    if directory.is_symlink() or not directory.is_dir():
        raise ValueError('Invalid cache ACK directory')
    body = ack['data']
    validate_ack(ack, body['snapshot_sha256'], body['code'])
    dest = directory / (body['snapshot_sha256'] + '.json')
    temp = directory / ('.' + uuid.uuid4().hex + '.partial')
    payload = json.dumps(ack, sort_keys=True, indent=2, ensure_ascii=False).encode()
    try:
        with temp.open('xb') as stream:
            stream.write(payload)
            stream.flush()
            os.fsync(stream.fileno())
        temp.chmod(0o644)
        try:
            os.link(temp, dest)
        except FileExistsError:
            if dest.is_symlink() or dest.read_bytes() != payload:
                raise ValueError('Existing cache ACK differs')
        if os.name == 'posix':
            fd = os.open(directory, os.O_RDONLY)
            try:
                os.fsync(fd)
            finally:
                os.close(fd)
    finally:
        temp.unlink(missing_ok=True)
    return dest
