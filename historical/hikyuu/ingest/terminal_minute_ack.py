"""Bind a chunk's delivery identity to a verified production receipt."""
import hashlib
import json
import os
from pathlib import Path
import re
import uuid


def digest(data):
    return hashlib.sha256(json.dumps(data, sort_keys=True, separators=(',', ':'),
                                     ensure_ascii=False, allow_nan=False).encode()).hexdigest()


def create_ack(receipt):
    if (receipt.get('status') != 'MINUTE_CHUNK_VERIFIED'
            or not re.fullmatch(r'[0-9a-f]{64}', str(receipt.get('bundle_sha256', '')))
            or not re.fullmatch(r'[0-9]{6}\.(SH|SZ|BJ)', str(receipt.get('code', '')))
            or any(type(receipt.get(k)) is not int or receipt[k] < 0
                   for k in ('source_rows', 'inserted_rows', 'identical_rows'))
            or receipt['source_rows'] == 0
            or receipt['inserted_rows'] + receipt['identical_rows'] != receipt['source_rows']):
        raise ValueError('Verified nonempty chunk receipt required')
    body = dict(schema='hikyuu-terminal-minute-ack-v1', status='ACK_VERIFIED',
        bundle_sha256=receipt['bundle_sha256'], code=receipt['code'],
        start=receipt['start'], end=receipt['end'], source_rows=receipt['source_rows'],
        inserted_rows=receipt['inserted_rows'], identical_rows=receipt['identical_rows'],
        query_id=receipt['query_id'], receipt_sha256=digest(receipt),
        cache_cleanup_authorized=False)
    return dict(data=body, sha256=digest(body))


def validate_ack(envelope, bundle_hash, code, first, last, source_rows):
    body = envelope.get('data')
    if not isinstance(body, dict) or envelope.get('sha256') != digest(body):
        raise ValueError('ACK integrity mismatch')
    if (body.get('schema') != 'hikyuu-terminal-minute-ack-v1'
            or body.get('status') != 'ACK_VERIFIED'
            or (body.get('bundle_sha256'), body.get('code'), body.get('start'), body.get('end'), body.get('source_rows'))
                != (bundle_hash, code, first, last, source_rows)
            or body.get('cache_cleanup_authorized') is not False
            or any(type(body.get(k)) is not int or body[k] < 0 for k in ('inserted_rows', 'identical_rows'))
            or body['inserted_rows'] + body['identical_rows'] != source_rows
            or source_rows <= 0):
        raise ValueError('ACK identity or coverage mismatch')
    return body


def write_ack(directory, envelope):
    """Create a complete immutable ACK; matching replays never replace it."""
    directory = Path(directory)
    directory.mkdir(mode=0o755, parents=True, exist_ok=True)
    if directory.is_symlink() or not directory.is_dir():
        raise ValueError('ACK directory is not a real directory')
    body = envelope['data']
    validate_ack(envelope, body['bundle_sha256'], body['code'], body['start'], body['end'], body['source_rows'])
    target = directory / (body['bundle_sha256'] + '.json')
    temporary = directory / ('.' + uuid.uuid4().hex + '.partial')
    payload = json.dumps(envelope, ensure_ascii=False, sort_keys=True, indent=2).encode('utf-8')
    try:
        with temporary.open('xb') as stream:
            stream.write(payload)
            stream.flush()
            os.fsync(stream.fileno())
        temporary.chmod(0o644)
        try:
            os.link(temporary, target)
        except FileExistsError:
            if target.is_symlink() or target.read_bytes() != payload:
                raise ValueError('Existing ACK differs; no replacement')
        if os.name == 'posix':
            fd = os.open(directory, os.O_RDONLY)
            try:
                os.fsync(fd)
            finally:
                os.close(fd)
    finally:
        temporary.unlink(missing_ok=True)
    return target
