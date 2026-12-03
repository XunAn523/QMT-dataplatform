"""Bounded binary pipe framing for the private storage subprocess.

The data frame is the already-canonical immutable archive payload, not a probe
command or a second representation. Control frames contain only bounded JSON.
"""
import json
import struct
from .metadata import canonical

CONTROL_BYTES=16384
PAYLOAD_BYTES=16*1024*1024


def read_exact(handle,count):
    chunks=[];remaining=count
    while remaining:
        chunk=handle.read(remaining)
        if not chunk:raise EOFError('incomplete private storage frame')
        chunks.append(chunk);remaining-=len(chunk)
    return b''.join(chunks)


def read_frame(handle,limit):
    first=handle.read(4)
    if not first:return None
    if len(first)!=4: first+=read_exact(handle,4-len(first))
    count=struct.unpack('<I',first)[0]
    if not 0<count<=limit:raise ValueError('private storage frame bound')
    return read_exact(handle,count)


def write_frame(handle,payload,limit):
    if not isinstance(payload,bytes) or not 0<len(payload)<=limit:
        raise ValueError('private storage frame bound')
    frame=struct.pack('<I',len(payload))+payload
    view=memoryview(frame)
    while view:
        count=handle.write(view)
        if not count:raise BrokenPipeError('private storage write made no progress')
        view=view[count:]
    handle.flush()


def read_control(handle):
    body=read_frame(handle,CONTROL_BYTES)
    return json.loads(body) if body else None


def write_control(handle,value):
    write_frame(handle,canonical(value),CONTROL_BYTES)
