"""Atomic, compressed projection of durable ACKs. Individual receipts remain authoritative."""
import gzip
import io
import json
import os
from pathlib import Path
import posixpath
import re
import time
import uuid

from historical.hikyuu.ingest.daily_market_backpressure import validate_result

NAME = 'ack-snapshot.json.gz'
COMPRESSED_LIMIT = 4 * 1024 * 1024
EXPANDED_LIMIT = 32 * 1024 * 1024


def compact(result):
    keys = ('schema','status','plan_sha256','trade_day','code','bundle_sha256',
            'cache_cleanup_authorized','production_writes')
    value = {key:result.get(key) for key in keys}
    if 'suspension_evidence' in result:
        value['suspension_evidence'] = result['suspension_evidence']
    if 'source_attempt' in result:
        value['source_attempt'] = result['source_attempt']
    value['periods'] = [dict({key:item.get(key) for key in ('table','status')},
                             **({'source_reason':item['source_reason']} if 'source_reason' in item else {}),
                             **({'period_end':item['period_end']} if 'period_end' in item else {}),
                             **({'recovered_from_unknown_outcome':True}
                                if item.get('recovered_from_unknown_outcome') is True else {}))
                        for item in result.get('periods', [])]
    return value


def validate_entries(entries, plan_sha, day):
    if not isinstance(entries,dict) or len(entries)>20000:
        raise ValueError('Invalid ACK snapshot inventory')
    for digest, result in entries.items():
        code = result.get('code') if isinstance(result,dict) else None
        if not re.fullmatch(r'[0-9a-f]{64}',digest) or not isinstance(code,str) or not re.fullmatch(r'\d{6}\.(SH|SZ|BJ)',code):
            raise ValueError('Invalid ACK snapshot identity')
        validate_result(result,plan_sha,day,code,digest)


class SnapshotPublisher:
    """Only used by the singleton receiver coordinator after atomic_notice succeeds."""
    def __init__(self, directory, plan_sha, day):
        self.directory = Path(directory)
        self.plan_sha, self.day = plan_sha, day
        self.entries = {}
        self.dirty = True
        self.last_flush = float('-inf')
        self.directory.mkdir(parents=True,exist_ok=True,mode=0o755)
        if self.directory.is_symlink(): raise ValueError('Invalid ACK directory')
        for path in sorted(self.directory.glob('*.json')):
            if not re.fullmatch(r'[0-9a-f]{64}\.json',path.name): continue
            if path.is_symlink() or path.stat().st_size>65536:
                raise ValueError('Invalid durable ACK')
            self.add(path.stem,json.loads(path.read_bytes()))
        self.flush()

    def add(self, digest, result):
        value = compact(result)
        validate_entries({digest:value},self.plan_sha,self.day)
        prior = self.entries.get(digest)
        if prior is not None and prior != value:
            raise ValueError('Durable ACK changed')
        if prior is None:
            self.entries[digest] = value
            self.dirty = True

    def flush(self):
        if not self.dirty: return
        value = dict(schema='daily-ack-snapshot-v1',plan_sha256=self.plan_sha,
                     trade_day=self.day,entries=self.entries)
        raw = json.dumps(value,sort_keys=True,separators=(',',':')).encode()
        if len(raw)>EXPANDED_LIMIT: raise ValueError('ACK snapshot too large')
        payload = gzip.compress(raw,compresslevel=1,mtime=0)
        if len(payload)>COMPRESSED_LIMIT: raise ValueError('Compressed ACK snapshot too large')
        target = self.directory / NAME
        if target.is_symlink(): raise ValueError('Invalid ACK snapshot path')
        temporary = self.directory / ('.ack-snapshot-' + uuid.uuid4().hex)
        with temporary.open('xb') as stream:
            stream.write(payload)
            stream.flush()
            os.fsync(stream.fileno())
        temporary.chmod(0o644)
        os.replace(temporary,target)
        from historical.hikyuu.ingest.daily_packed_delivery import _sync_directory
        _sync_directory(self.directory)
        self.dirty = False
        self.last_flush = time.monotonic()

    def flush_if_due(self):
        if self.dirty and time.monotonic()-self.last_flush>=1:
            self.flush()


class SnapshotReader:
    def __init__(self, sftp, directory, plan_sha, day, *, clock=time.monotonic):
        self.sftp,self.path = sftp,posixpath.join(directory,NAME)
        self.plan_sha,self.day = plan_sha,day
        self.clock,self.last = clock,float('-inf')
        self.entries = {}

    def refresh(self, force=False):
        if not force and self.clock()-self.last<1: return
        # A single open/read/close gets all confirmations. The receiver atomically
        # replaces the snapshot, so readers never observe half a JSON document.
        with self.sftp.open(self.path,'rb') as stream:
            data = stream.read(COMPRESSED_LIMIT+1)
        if len(data)>COMPRESSED_LIMIT: raise ValueError('ACK snapshot too large')
        with gzip.GzipFile(fileobj=io.BytesIO(data)) as stream:
            raw = stream.read(EXPANDED_LIMIT+1)
        if len(raw)>EXPANDED_LIMIT: raise ValueError('Expanded ACK snapshot too large')
        value = json.loads(raw)
        if (value.get('schema')!='daily-ack-snapshot-v1' or value.get('plan_sha256')!=self.plan_sha
                or value.get('trade_day')!=self.day):
            raise ValueError('ACK snapshot belongs to another run')
        entries = value.get('entries')
        validate_entries(entries,self.plan_sha,self.day)
        for digest,result in self.entries.items():
            if entries.get(digest,result)!=result: raise ValueError('ACK snapshot changed a receipt')
        self.entries.update(entries)
        self.last = self.clock()

    def get(self, digest): return self.entries.get(digest)
