"""Immutable file operations. Call only via the storage I/O executor/process."""
import ctypes
from hashlib import file_digest, sha256
import json
import os
import re
from pathlib import Path
import shutil
import struct
from uuid import uuid4

import pyarrow as pa
import pyarrow.parquet as pq
from realtime.fit_archive.records import (MAX_BYTES, MAX_ROWS, canonical, validate_group, encode,
    sha, batch_identity, IntegrityError, ArchiveError)

PARQUET_SCHEMA=pa.schema([
    ('seq',pa.int64()),('end',pa.int64()),('record_id',pa.string()),
    ('content_sha256',pa.string()),('payload',pa.binary()),
],metadata={b'qmt_schema':b'l2_fit_archive.v1'})


def safe_path(root, relative):
    supplied=Path(root).absolute()
    if any(p.is_symlink() or (hasattr(p,'is_junction') and p.is_junction()) for p in (supplied,*supplied.parents)):
        raise IntegrityError('archive root reparse point rejected')
    root=supplied.resolve()
    if not isinstance(relative,str) or not relative or Path(relative).is_absolute() or '\0' in relative:
        raise IntegrityError('invalid relative archive reference')
    path=root/relative
    if not path.resolve().is_relative_to(root):
        raise IntegrityError('archive reference escapes its root')
    for item in (path,*path.parents):
        if item.is_symlink() or (hasattr(item,'is_junction') and item.is_junction()):
            raise IntegrityError('archive reparse reference rejected')
        if item==root:break
    if os.name=='nt':
        text=str(path)
        if not text.startswith('\\\\?\\'):
            path=Path('\\\\?\\UNC\\'+text[2:] if text.startswith('\\\\') else '\\\\?\\'+text)
    return path


def native_payload(root, location):
    p=location['position']
    size=p['size']
    if type(size) is not int or not 176<=size<=MAX_BYTES+176 or type(p['offset']) is not int or p['offset']<0:
        raise IntegrityError('native receipt extent')
    path=safe_path(root,location['directory'])/f"segment-{p['segment']:020}.qjl"
    with path.open('rb') as handle:
        handle.seek(p['offset']);frame=handle.read(size)
    if len(frame)!=size or frame[:8]!=b'QMTJNL01' or struct.unpack_from('<II',frame,8)!=(1,128):
        raise IntegrityError('native receipt header')
    seq,epoch,stream,hi,lo,count=struct.unpack_from('<6Q',frame,16)
    if (seq,epoch,stream)!=(p['sequence'],p['epoch'],p['stream']) or count!=size-176:
        raise IntegrityError('native receipt identity/length')
    if struct.pack('>QQ',hi,lo).hex()!=p['request_id'] or any(frame[96:128]):
        raise IntegrityError('native request identity/reserved bytes')
    payload=frame[128:-48]
    if (frame[-48:-40]!=b'QMTEND01' or struct.unpack_from('<Q',frame,size-40)[0]!=seq
            or sha256(payload).digest()!=frame[64:96] or sha256(frame[:-48]).digest()!=frame[-32:]
            or frame[64:96].hex()!=p['payload_sha256'] or frame[-32:].hex()!=p['record_sha256']):
        raise IntegrityError('native committed record checksum')
    return payload


def archive_rows(payload, batch=None):
    if len(payload)>MAX_BYTES:
        raise IntegrityError('archive payload bound')
    rows=json.loads(payload)
    if validate_group(rows)!=payload:
        raise IntegrityError('archive payload not canonical')
    if batch is not None and (len(rows)!=batch['row_count'] or rows[0]['seq']!=batch['first_seq']
            or rows[-1]['end']!=batch['last_seq'] or sha(encode(rows))!=batch['rows_sha256'].hex()
            or batch_identity(rows[0]['stream'],rows[0]['seq'],rows[-1]['end'])!=batch['batch_id']):
        raise IntegrityError('archive manifest content differs')
    return rows


def arrow_rows(rows):
    return [dict(seq=r['seq'],end=r['end'],record_id=r['record_id'],content_sha256=r['content_sha256'],
                 payload=canonical(r)) for r in rows]


def durable_move(source,target):
    if os.name=='nt':
        move=ctypes.WinDLL('kernel32',use_last_error=True).MoveFileExW
        move.argtypes=(ctypes.c_wchar_p,ctypes.c_wchar_p,ctypes.c_uint);move.restype=ctypes.c_int
        if not move(str(source),str(target),0x8):raise ctypes.WinError(ctypes.get_last_error())
    else:
        os.rename(source,target)
        fd=os.open(target.parent,os.O_RDONLY|os.O_DIRECTORY)
        try:os.fsync(fd)
        finally:os.close(fd)


def file_sha(path):
    with path.open('rb') as source:return file_digest(source,'sha256').hexdigest()


def delete_parquet(root,reference):
    # The current writer owns one immutable row group per file.
    if reference.get('group')!=0 or set(reference)!={'path','sha256','group'}:
        raise IntegrityError('unsupported GC object reference')
    if not re.fullmatch(r'parquet/day=\d{4}-\d{2}-\d{2}/kind=decision_bundle/bucket=[0-9a-f]{2}/[0-9a-f]{64}\.parquet',reference['path']):
        raise IntegrityError('unowned GC object path')
    path=safe_path(root,reference['path'])
    if path.exists():
        if file_sha(path)!=reference['sha256']:raise IntegrityError('GC object identity changed')
        path.unlink()
    if os.name!='nt':
        descriptor=os.open(path.parent,os.O_RDONLY|os.O_DIRECTORY)
        try:os.fsync(descriptor)
        finally:os.close(descriptor)


def read_parquet(root, reference, batch):
    path=safe_path(root,reference['path'])
    if file_sha(path)!=reference['sha256']:
        raise IntegrityError('Parquet file checksum')
    with path.open('rb') as handle,pq.ParquetFile(handle) as parquet:
        group=reference['group']
        if (not parquet.schema_arrow.equals(PARQUET_SCHEMA,check_metadata=True)
                or not 0<=group<parquet.num_row_groups or parquet.num_row_groups>64
                or parquet.metadata.row_group(group).num_rows!=batch['row_count']
                or parquet.metadata.row_group(group).total_byte_size>128*1024*1024):
            raise IntegrityError('Parquet schema/row bounds')
        columns=parquet.read_row_group(group).to_pylist()
    payload=b'['+b','.join(r['payload'] for r in columns)+b']'
    rows=archive_rows(payload,batch)
    if columns!=arrow_rows(rows):raise IntegrityError('Parquet index content differs')
    return rows


def write_parquet(root, batch, rows, *, reserve_bytes=256*1024*1024):
    # One immutable group initially. Pack/compact can later share this schema;
    # GC must account for every group before deleting a shared object.
    meta=rows[0]['stream'];bucket=sha256((meta['run']+meta['shard']).encode()).hexdigest()[:2]
    relative=f"parquet/day={meta['day']}/kind=decision_bundle/bucket={bucket}/{batch['batch_id']}.parquet"
    path=safe_path(root,relative)
    if not path.exists():
        payload=validate_group(rows)
        if shutil.disk_usage(root).free<reserve_bytes+len(payload)*2+65536:
            raise ArchiveError('Parquet free space reserve')
        path.parent.mkdir(parents=True,exist_ok=True)
        temp=path.with_suffix('.'+uuid4().hex+'.partial')
        with temp.open('xb') as handle:
            pq.write_table(pa.Table.from_pylist(arrow_rows(rows),schema=PARQUET_SCHEMA),handle,compression='zstd',row_group_size=MAX_ROWS)
            handle.flush();os.fsync(handle.fileno())
        durable_move(temp,path)
    reference=dict(path=relative,sha256=file_sha(path),group=0)
    if canonical(read_parquet(root,reference,batch))!=canonical(rows):
        raise IntegrityError('Parquet round-trip content differs')
    return reference
