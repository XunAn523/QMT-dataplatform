"""Bounded primitive snapshots on an anonymous parent/child pipe, never a public codec.

marshal is used only between this release's trusted SDK-free parent and child;
network/SDK bytes are values in a snapshot, never decoded as marshal packets.
"""
from base64 import b64encode
import json,marshal

MAGIC=b'DP-private-snapshot\x01'
MAX_BYTES=8*1024*1024


def pack(value):
    body=MAGIC+marshal.dumps(value,4)
    if len(body)>MAX_BYTES:raise ValueError('auxiliary snapshot budget')
    return body


def unpack(body):
    if not body.startswith(MAGIC) or len(body)>MAX_BYTES:raise ValueError('private snapshot required')
    value=marshal.loads(body[len(MAGIC):])
    if not isinstance(value,dict):raise ValueError('private snapshot object required')
    return value


def render(body):
    if not body.startswith(MAGIC):return body
    value=unpack(body)
    raw_maxima=value.pop('_raw_book_maxima',None)
    if raw_maxima is not None:
        from realtime.split_runtime.maximum_packets import wire
        value['book_send_attribution_maxima']=wire(raw_maxima)
    publication=value.get('publication_observations',{})
    if '_encoded_publication_records' in publication:
        rows,maxima=publication.pop('_encoded_publication_records')
        publication.update(records=[json.loads(row) for row in rows],
            maximum_records={key:json.loads(row) for key,row in maxima.items()})
    parts=value.pop('_encoded_tail_records',None)
    if parts is not None:
        rows,maxima=parts
        value.update(records=[json.loads(row) for row in rows],record_maxima=[json.loads(row) for row in maxima])
    maxima=value.pop('_compressed_book_maxima',None)
    if maxima is not None:
        value['book_send_attribution_maxima']=dict(schema='book-maxima.zlib-json.v1',scopes={
            scope:{stage:dict(event_base64=b64encode(raw).decode('ascii'),maximum_stage_ns=elapsed)
                   for stage,(raw,elapsed) in records.items()} for scope,records in maxima.items()})
    aggregate=value.get('aggregate',{})
    for key in ('first_details','last_details'):
        detail=aggregate.get(key)
        if isinstance(detail,dict) and 'raw_payload_bytes' in detail:
            raw=detail.pop('raw_payload_bytes')
            detail['raw_payload_base64']=None if raw is None else b64encode(raw).decode('ascii')
    return json.dumps(value,allow_nan=False,ensure_ascii=False,sort_keys=True,separators=(',',':')).encode()
