import json

from realtime.split_runtime.precise_attribution import PreciseBookAttribution,STAGES
from realtime.tests.runtime.test_precise_book_attribution import trace


def test_all_22_maximum_slots_survive_cache_and_streaming_competition():
    observer=PreciseBookAttribution()
    for initial in (True,False):
        for n in range(40):
            row=dict(trace(),event_key='event-'+str(n),source_sequence=n+1,gateway_pid=2,
                gateway_boot_id='boot',gateway_received_mono_ns=90,pool_inserted_mono_ns=100,
                diagnostic_context='x'*5000)
            observer.record(row,110+n,boot_id='boot',initial=initial)
    records=observer.records()
    assert all(set(rows)==set((*STAGES,'hotpath')) for rows in records.values())
    assert observer.metrics()['maximum_records_omitted_total']==0
    assert observer.metrics()['maximum_records_bytes']<=32768
    for rows in records.values():
        for row in rows.values():assert sum(row['stages_ns'].values())==row['elapsed_ns']


def test_ingest_call_meter_preserves_original_worker_and_records_post_work(monkeypatch):
    from realtime.tests.runtime.test_split_l2_stage_timing import run
    lane=run(monkeypatch)
    assert lane.ingest_call_histogram['count']==lane.stats['input']
    row=lane.ingest_call_maximum
    assert row['call_elapsed_ns']>=row['processing_finished_mono_ns']-row['input_started_mono_ns']
    assert row['post_worker_ns']>=0
    assert lane.population_metrics()['complete_timing']


def test_prepared_book_body_is_identical_to_old_sorted_wire():
    from realtime.split_runtime.infra import encode
    from realtime.split_runtime.l2_output import encode_message,encode_book_message
    book=dict(symbol='600900.SH',quality='PARTIAL',bids=[dict(price=10.2,quantity=100)],
        quality_reasons=['测试'],quantity_unit='SHARE',source_time_ns=None)
    message=dict(kind='data',stream='l2_book',payload=book,timing=dict(input_mono_ns=123),cache_reset_epoch_ns=77)
    checkpoint=encode(book)
    assert encode_book_message(message,checkpoint)==encode_message(message)
    assert json.loads(checkpoint)==book


def test_scalar_trace_size_preserves_exact_byte_budget_without_duplicate_encoding():
    from realtime.split_runtime.gateway import scalar_trace_size,encode
    for row in (dict(trace(),gateway_pid=2),dict(unicode='证券',escaped='"\\\n',truth=True,none=None,n=-123)):
        assert scalar_trace_size(row)==len(encode(row))
    assert scalar_trace_size(dict(unbounded=[]))>2048
