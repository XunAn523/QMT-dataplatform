import json,zlib
from realtime.split_runtime.precise_attribution import PreciseBookAttribution,PreparedBookTrace
from realtime.tests.runtime.test_precise_book_attribution import trace
from realtime.split_runtime.aux_snapshot import pack,render


def test_maximum_record_never_formats_or_compresses_on_send_loop(monkeypatch):
    value=dict(trace(),gateway_received_mono_ns=90,pool_inserted_mono_ns=100,gateway_pid=20,gateway_boot_id='boot')
    prepared=PreparedBookTrace(value);evidence=PreciseBookAttribution()
    with monkeypatch.context() as patch:
        patch.setattr(json,'dumps',lambda *a,**k:(_ for _ in ()).throw(AssertionError('hot JSON')))
        patch.setattr(zlib,'compress',lambda *a,**k:(_ for _ in ()).throw(AssertionError('hot zlib')))
        evidence.record(value,120,boot_id='boot',initial=False,prepared=prepared)
    body=pack(dict(_raw_book_maxima=evidence.maxima))
    rendered=json.loads(render(body))['book_send_attribution_maxima']
    from realtime.split_runtime.precise_attribution import decode_maximum_records
    assert decode_maximum_records(rendered)==evidence.records()
    assert evidence.metrics()['maximum_records_omitted_total']==0


def test_later_trace_mutation_cannot_change_retained_maximum():
    value=dict(trace(),gateway_received_mono_ns=90,pool_inserted_mono_ns=100,gateway_pid=20,gateway_boot_id='boot')
    evidence=PreciseBookAttribution();evidence.record(value,120,boot_id='boot',initial=False)
    original=evidence.records();value['source_sequence']=100
    assert evidence.records()==original
