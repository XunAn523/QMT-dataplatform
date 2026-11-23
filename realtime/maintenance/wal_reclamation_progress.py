"""Read-only, bounded per-segment wait windows; never authorizes deletion."""
def progress(eligible,previous,*,mono_ns,boot_id):
    if len(eligible)>4096:raise ValueError('reclamation monitor inventory bound')
    same=isinstance(previous,dict) and previous.get('boot_id')==boot_id
    old=previous.get('eligible',{}) if same else {}
    rows={}
    for key,details in eligible.items():
        before=old.get(key,{})
        since=before.get('eligible_since_mono_ns',mono_ns)
        if type(since) is not int or not 0<=since<=mono_ns:since=mono_ns
        rows[key]=dict(details,eligible_since_mono_ns=since)
    return dict(schema='wal-reclamation-window.v1',boot_id=boot_id,eligible=rows,
        observation_initialized=not same,observed_mono_ns=mono_ns,
        oldest_wait_seconds=max(((mono_ns-v['eligible_since_mono_ns'])//1_000_000_000 for v in rows.values()),default=0),
        pending_bytes=sum(v['bytes'] for v in rows.values()),
        progressed_segments=len(set(old)-set(rows)),
        proof_scope='sealed_and_watermark_covered_with_bound_manifest; reclaimer_still_verifies_WAL_and_Parquet')
