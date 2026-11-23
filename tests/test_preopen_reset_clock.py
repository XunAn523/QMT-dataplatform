from types import SimpleNamespace

from realtime.maintenance.preopen_reset import PreopenReset
from realtime.split_runtime.protocol import timestamp

DAY='2026-11-10'


def test_shanghai_clock_once_within_window_and_does_not_mark_session_closed(tmp_path):
    reset=PreopenReset('l1',active=True,journal=tmp_path/'reset.json')
    calls=[]
    assert not reset.run(timestamp(DAY,8,49,59),lambda epoch:calls.append(epoch))
    assert reset.run(timestamp(DAY,8,50),lambda epoch:calls.append(epoch) or {'cleared':True})
    assert not reset.run(timestamp(DAY,8,51),lambda epoch:calls.append(epoch))
    assert calls==[timestamp(DAY,8,50)] and reset.status['phase']=='DONE'
    assert 'cleaned' not in reset.status
    reboot=PreopenReset('l1',active=True,journal=tmp_path/'reset.json')
    assert not reboot.run(timestamp(DAY,8,55),lambda epoch:calls.append(epoch))
    assert reboot.status['cold_start'] and len(calls)==1


def test_no_late_market_cleanup_and_no_unbounded_retry():
    reset=PreopenReset('l2',active=True)
    def forbidden(epoch):raise AssertionError('must not delete in trading window')
    assert not reset.run(timestamp(DAY,9,15),forbidden)
    assert reset.status['phase']=='MISSED'
    reset=PreopenReset('l2',active=True);calls=[]
    def fail(epoch):calls.append(epoch);raise RuntimeError('failed writer join')
    assert not reset.run(timestamp(DAY,8,50),fail)
    assert not reset.run(timestamp(DAY,8,51),fail)
    assert reset.status['phase']=='FAILED' and len(calls)==1


def test_pre_reset_sdk_frames_and_old_internal_publications_cannot_refill():
    mono=[100];reset=PreopenReset('raw-l1',active=True,mono_clock=lambda:mono[0]);cutoff=timestamp(DAY,8,50)
    assert not reset.allow_raw(SimpleNamespace(metadata={'received_at_mono_ns':99}),cutoff)
    assert reset.allow_raw(SimpleNamespace(received_at_utc_ns=1,metadata={'received_at_mono_ns':100}),cutoff)
    assert not reset.allow_raw(SimpleNamespace(received_at_utc_ns=cutoff),cutoff)
    assert not reset.allow_publication({'cache_reset_epoch_ns':0},cutoff)
    assert reset.allow_publication({'cache_reset_epoch_ns':cutoff},cutoff)
    assert reset.cutoff(timestamp('2026-11-11',8,49))==0
    assert reset.cutoff(timestamp('2026-11-11',8,50))==timestamp('2026-11-11',8,50)


def test_same_day_wall_clock_rollback_cannot_reopen_previous_cache_generation():
    mono=[100];reset=PreopenReset('l2',active=True,mono_clock=lambda:mono[0])
    cutoff=timestamp(DAY,8,50);reset.run(cutoff,lambda _: {})
    assert reset.cutoff(timestamp(DAY,8,49))==cutoff
    assert not reset.allow_raw(SimpleNamespace(metadata={'received_at_mono_ns':99}),timestamp(DAY,8,49))
    mono[0]=200
    assert reset.allow_raw(SimpleNamespace(received_at_utc_ns=1,metadata={'received_at_mono_ns':150}),timestamp(DAY,8,49))
    assert not reset.run(timestamp(DAY,8,49),lambda _:1/0)


def test_disabled_policy_preserves_existing_behavior():
    reset=PreopenReset('gateway',active=False)
    assert not reset.run(timestamp(DAY,8,50),lambda epoch:1/0)
    assert reset.allow_raw(SimpleNamespace(received_at_utc_ns=1),timestamp(DAY,9))
    assert reset.allow_publication({},timestamp(DAY,9))


def test_failed_or_interrupted_attempt_not_retried_and_failure_evidence_survives_next_day(tmp_path):
    path=tmp_path/'reset.json';calls=[]
    reset=PreopenReset('l2',active=True,journal=path)
    def fail(epoch):calls.append(epoch);raise RuntimeError('I/O failed')
    reset.run(timestamp(DAY,8,50),fail)
    failure=tmp_path/'reset.failure-2026-11-10.json'
    assert failure.exists()
    reboot=PreopenReset('l2',active=True,journal=path)
    assert not reboot.run(timestamp(DAY,8,55),lambda epoch:calls.append(epoch))
    assert reboot.status['phase']=='FAILED' and len(calls)==1
    assert reboot.cutoff(timestamp('2026-11-11',8,49))==0
    assert reboot.status['phase']=='WAITING'
    assert reboot.run(timestamp('2026-11-11',8,50),lambda epoch:calls.append(epoch))
    assert len(calls)==2 and failure.exists()


def test_monitor_proof_is_separate_from_data_delivery():
    from realtime.maintenance.preopen_reset import verified_status
    assert verified_status({},timestamp(DAY,9),required=True) is False
    assert verified_status({'enabled':True,'phase':'FAILED'},timestamp(DAY,8,50)) is False
    reset=PreopenReset('gateway',active=True)
    reset.run(timestamp(DAY,8,50),lambda epoch:{})
    assert verified_status(reset.status,timestamp(DAY,9)) is True
