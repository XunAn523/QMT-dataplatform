"""Prepare empty live structures; never restore stored Book data or clocks."""


def prepare_lane(engine,read,*,now_ns,incident):
    if read('cleaned',False):engine.clear()
    # Degradation/invalidations belong to preparation, not the first data event.
    # No synthetic fact is ingested and no source epoch is inferred from wall time.
    emit=engine.emit
    engine.emit=lambda *_:False
    try:engine.gap(None,'SOURCE_RESTART',now_ns)
    finally:engine.emit=emit
    engine.initial_epoch_prepared=True
    return dict(day=engine.day,ready=True,recovered_symbols=0,business_inputs=0,restore_enabled=False,
        epoch_bound=False,storage_mode=engine.storage_mode,
        scope='fresh_memory_only; waiting_for_live_quote; source_time_admission_unchanged')
