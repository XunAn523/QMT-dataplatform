"""Book-only prepared JSON; retain the existing multipart transport contract.

Only the explicitly enabled L2 function owner uses this adapter. Original
publishers and their encoding/transport parameters are untouched.
"""
import json
from collections import deque
from realtime.split_runtime.hotpath import empty_histogram, observe
from realtime.runtime.zmq_live_bus import LIVE_WIRE_VERSION


class PublicationObservations:
    """Local send-return edges cannot be retroactively embedded in sent bytes."""
    def __init__(self):
        self.attempts = self.failed = self.invalid = self.omitted = 0
        self.stages = {name: empty_histogram() for name in ('encode', 'cache_commit', 'send_attempt')}
        self.rows = deque(maxlen=12)
        self.evicted = 0
        self.maxima={}

    def record(self, identity, started, encoded, sending, finished, success,*,cpu_edges=None):
        self.attempts += 1
        self.failed += int(not success)
        if not (0 < started <= encoded <= sending <= finished):
            self.invalid += 1
            return
        record = identity.get('source_sequence', 0) % 64 == 0
        maxima=[]
        for name, elapsed in (('encode', encoded-started), ('cache_commit', sending-encoded),
                              ('send_attempt', finished-sending)):
            histogram = self.stages[name]
            if elapsed>histogram['max_ns']:maxima.append(name);record=True
            observe(histogram, elapsed)
        if record:
            row = {key: identity[key] for key in ('event_key', 'symbol', 'source_sequence',
                'source_session_id', 'source_generation', 'raw_payload_sha256', 'worker_pid', 'boot_id')
                if key in identity}
            row.update(publication_started_mono_ns=started, encoded_mono_ns=encoded,
                send_started_mono_ns=sending, send_finished_mono_ns=finished, success=bool(success))
            if cpu_edges is not None:
                row['thread_cpu_ns']=dict(zip(('encode','cache_commit','send_attempt'),
                    (b-a for a,b in zip(cpu_edges,cpu_edges[1:]))))
            body=json.dumps(row,allow_nan=False,separators=(',',':')).encode()
            if len(body) > 1024:
                self.omitted += 1
            else:
                self.evicted += int(len(self.rows) == self.rows.maxlen)
                self.rows.append(body)
                for name in maxima:self.maxima[name]=body

    def metrics(self,*,encoded=False,copy=True):
        value=dict(scope='local_publication_attempt_not_delivery; sampled_or_new_maximum',
            attempts=self.attempts, send_failed=self.failed, invalid=self.invalid, omitted=self.omitted,
            records_evicted=self.evicted,
            stages={key: dict(value, buckets=list(value['buckets'])) for key, value in self.stages.items()} if copy else self.stages)
        if encoded:value['_encoded_publication_records']=(tuple(self.rows),dict(self.maxima))
        else:value.update(records=[json.loads(body) for body in self.rows],
            maximum_records={key:json.loads(body) for key,body in self.maxima.items()})
        return value


def encode_message(payload):
    return json.dumps({'version': LIVE_WIRE_VERSION, 'payload': payload},
        ensure_ascii=False, allow_nan=False, sort_keys=True, separators=(',', ':')).encode('utf-8')


def encode_book_message(message,book_body):
    """Reuse this exact immutable Book JSON for the wire and checkpoint.

    Only the L2 owner supplies book_body, freshly encoded from message.payload.
    All other fields retain the existing sorted finite JSON encoding.
    """
    if not isinstance(book_body,bytes) or message.get('stream')!='l2_book':
        raise ValueError('prepared Book bytes required')
    encode=lambda value:json.dumps(value,ensure_ascii=False,allow_nan=False,
        sort_keys=True,separators=(',',':')).encode('utf-8')
    internal=b'{'+b','.join(encode(key)+b':'+(book_body if key=='payload' else encode(message[key]))
        for key in sorted(message))+b'}'
    return b'{"payload":'+internal+b',"version":'+encode(LIVE_WIRE_VERSION)+b'}'


def publish_encoded(publisher, sequence, body):
    from realtime.split_runtime.book_ipc import PreparedBookWire
    if isinstance(body,PreparedBookWire):
        if type(sequence) is not int or sequence<=0 or len(body)>publisher._max_json_payload_bytes:
            raise ValueError('private Book sequence/byte budget')
        return publisher._send((publisher._cached_topic_bytes('split.l2'),
            publisher._transport_header(sequence),body.header,body.body))
    # body comes only from encode_message, which already verifies finite JSON.
    if type(sequence) is not int or sequence <= 0 or not isinstance(body, bytes):
        raise ValueError('positive sequence and immutable prepared JSON required')
    if len(body) > publisher._max_json_payload_bytes:
        raise ValueError('live JSON payload exceeds its fixed bound')
    return publisher._send((publisher._cached_topic_bytes('split.l2'),
                            publisher._transport_header(sequence), body))
