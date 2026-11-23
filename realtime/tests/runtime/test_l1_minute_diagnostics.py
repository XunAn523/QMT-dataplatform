from realtime.tests.runtime.l1_source_fixtures import source_tick
from realtime.tests.runtime.test_l1_closing_finalization import lane, END, DEADLINE


def test_received_wal_built_and_duplicate_counts_are_distinct(tmp_path):
    with lane(tmp_path) as (engine,state,raw,sent,incidents,io):
        engine.ingest(raw,END-500_000_000)
        engine.ingest(raw,END-400_000_000)
        source_tick(engine,DEADLINE+1)
        rows=engine.minute_evidence()['rows']
        assert len(rows)==1
        row=rows[0]
        assert row['observed']==2 and row['wal_appended']==1
        assert row['wal_rejected_or_duplicate']==1 and row['built']==1
        assert row['first_source_sequence']==row['last_source_sequence']==raw.source_sequence
        assert len(row['last_payload_sha256'])==64


def test_minute_diagnostics_have_two_minute_and_symbol_bounds():
    from realtime.split_runtime.minute_diagnostics import MinuteDiagnostics
    d=MinuteDiagnostics(('600900.SH',))
    for m in range(100,110):
        d.advance(m)
        d.note('600900.SH',m,'built')
    value=d.snapshot()
    assert [r['minute'] for r in value['rows']]==[108,109]
    assert not d.note('unapproved',109,'built')
    assert not d.note('600900.SH',100,'built')
    assert d.snapshot()['out_of_scope']==2
