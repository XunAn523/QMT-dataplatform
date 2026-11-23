from realtime.split_runtime.maintenance_slice import MaintenanceSlice
from realtime.split_runtime.blocking_observation import ActivityRecorder
from realtime.split_runtime.aux_snapshot import pack,unpack


def test_refresh_is_sliced_without_losing_remaining_keys_or_replacing_live_body():
    work=MaintenanceSlice(max_items=100)
    assert work.arm(range(15))
    assert not work.arm(range(15))
    seen=[]
    assert work.run(seen.append,limit=4,budget_ns=10**9)==4
    assert work.metrics()['pending']==11
    while work.metrics()['pending']:work.run(seen.append,limit=4,budget_ns=10**9)
    assert seen==list(range(15))
    assert work.metrics()['deferred_rearms']==1


def test_borrowed_owner_histograms_are_frozen_before_any_later_update():
    activity=ActivityRecorder()
    activity.finish(activity.begin('test'))
    view=activity.metrics(copy=False)
    assert view['stages'] is activity.histograms
    body=pack(view)
    activity.finish(activity.begin('test'))
    assert unpack(body)['stages']['test']['count']==1
    assert activity.metrics()['stages']['test']['count']==2
