"""One strict derived input projection; original bytes and metadata stay owned."""
import json
from realtime.providers.qmt.normalizer import _raise_non_finite

def decode_document(raw):
    try:return json.loads(raw.raw_payload,parse_constant=_raise_non_finite)
    except (ValueError,UnicodeDecodeError,TypeError):return None
