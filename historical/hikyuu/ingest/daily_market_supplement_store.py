"""Persist bounded supplement artifacts without replacing existing evidence."""
import hashlib
import json
import os
from pathlib import Path
import re
import uuid
from historical.hikyuu.ingest.daily_market_supplement_index import decode as decode_index, key as index_key


def _directory(path):
    path = Path(path)
    if path.is_symlink():
        raise ValueError('Invalid supplement artifact directory')
    try:
        path.mkdir(mode=0o755, parents=False)
    except FileExistsError:
        if path.is_symlink() or not path.is_dir():
            raise ValueError('Invalid supplement artifact directory')
    else:
        # The root service uses UMask=0027, while the authenticated terminal
        # must traverse this directory to read non-secret lease artifacts.
        if os.name == 'posix':
            path.chmod(0o755)
    if os.name == 'posix' and path.stat().st_mode & 0o005 != 0o005:
        raise ValueError('Supplement directory is not readable by the terminal')
    return path


def persist(directory, prefix, payload):
    directory = Path(directory)
    if (not re.fullmatch(r'(plan|calendar|supplement)_', prefix)
            or not isinstance(payload, bytes) or not 0 < len(payload) <= 4 * 1024 * 1024):
        raise ValueError('Invalid supplement artifact')
    _directory(directory)
    digest = hashlib.sha256(payload).hexdigest()
    target = directory / (prefix + digest + '.json')
    temp = directory / ('.' + uuid.uuid4().hex + '.partial')
    try:
        with temp.open('xb') as stream:
            stream.write(payload)
            stream.flush()
            os.fsync(stream.fileno())
        temp.chmod(0o644)
        try:
            os.link(temp, target)
        except FileExistsError:
            if target.is_symlink() or not target.is_file() or target.read_bytes() != payload:
                raise ValueError('Existing supplement artifact differs')
        if os.name == 'posix':
            fd = os.open(directory, os.O_RDONLY)
            try:
                os.fsync(fd)
            finally:
                os.close(fd)
    finally:
        temp.unlink(missing_ok=True)
    return target, digest


def bind_index(directory, original_sha, updated_sha, trade_day, manifest_sha, listing_dates_sha):
    for value in (original_sha, updated_sha, manifest_sha, listing_dates_sha):
        if not isinstance(value, str) or not re.fullmatch(r'[0-9a-f]{64}', value):
            raise ValueError('Invalid supplement index digest')
    if not isinstance(trade_day, str) or not re.fullmatch(r'[0-9]{4}-[0-9]{2}-[0-9]{2}', trade_day):
        raise ValueError('Invalid supplement index day')
    from datetime import date
    date.fromisoformat(trade_day)
    directory = _directory(directory)
    key = index_key(original_sha, updated_sha, trade_day)
    target = directory / ('index_' + key + '.json')
    value = dict(schema='terminal-daily-supplement-index-v1', original_plan_sha256=original_sha,
                 plan_sha256=updated_sha, trade_day=trade_day, manifest_sha256=manifest_sha,
                 listing_dates_sha256=listing_dates_sha)
    payload = json.dumps(value, sort_keys=True, separators=(',', ':')).encode()
    temp = directory / ('.' + uuid.uuid4().hex + '.partial')
    try:
        with temp.open('xb') as stream:
            stream.write(payload)
            stream.flush()
            os.fsync(stream.fileno())
        temp.chmod(0o644)
        try:
            os.link(temp, target)
        except FileExistsError:
            pass
        if target.is_symlink() or not target.is_file() or target.stat().st_size > 4096:
            raise ValueError('Invalid existing supplement index')
        existing = decode_index(target.read_bytes(), key)
        if any(existing.get(k) != value[k] for k in value if k != 'manifest_sha256'):
            raise ValueError('Existing supplement index differs')
        if os.name == 'posix':
            fd = os.open(directory, os.O_RDONLY)
            try:
                os.fsync(fd)
            finally:
                os.close(fd)
        return target, existing['manifest_sha256']
    finally:
        temp.unlink(missing_ok=True)


def bind_completion(directory, index_key, receipt_sha):
    for value in (index_key, receipt_sha):
        if not isinstance(value, str) or not re.fullmatch(r'[0-9a-f]{64}', value):
            raise ValueError('Invalid supplement completion digest')
    directory = Path(directory)
    if directory.is_symlink() or not directory.is_dir():
        raise ValueError('Invalid supplement completion directory')
    target = directory / ('completed_' + index_key + '.json')
    temp = directory / ('.' + uuid.uuid4().hex + '.partial')
    payload = json.dumps(dict(schema='terminal-daily-supplement-completion-v1',
                              index_key=index_key, receipt_sha256=receipt_sha),
                         sort_keys=True, separators=(',', ':')).encode()
    try:
        with temp.open('xb') as stream:
            stream.write(payload)
            stream.flush()
            os.fsync(stream.fileno())
        temp.chmod(0o644)
        try:
            os.link(temp, target)
        except FileExistsError:
            if target.is_symlink() or not target.is_file() or target.read_bytes() != payload:
                raise ValueError('Existing supplement completion differs')
        if os.name == 'posix':
            fd = os.open(directory, os.O_RDONLY)
            try: os.fsync(fd)
            finally: os.close(fd)
    finally:
        temp.unlink(missing_ok=True)
    return target
