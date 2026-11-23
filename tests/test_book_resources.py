import pytest
from realtime.runtime.book_resources import assess_resources, render_limits

EVIDENCE=('complete_process_tree','pid_generations_stable','required_cpu_stat_present',
          'required_pressure_present','required_fd_tasks_present','required_network_present',
          'all_queues_within_budget','memory_growth_bounded')


def config():
    return dict(partitions=2,replicas=2,worker_cpu_millicores=1000,worker_memory_bytes=1000000,
                router_cpu_millicores=1000,router_memory_bytes=1000000,gateway_cpu_millicores=1000,
                gateway_memory_bytes=1000000,recovery_cpu_millicores=1000,recovery_memory_bytes=2000000,
                protected_cpu_millicores=1000,protected_memory_bytes=1000000,tasks_max=64,limit_nofile=1024,
                io_weight=100,max_connections=4,connection_queue_bytes=1000)


def test_aggregate_budget_and_recovery_peak_not_steady_rss_only():
    observation=dict(worker_steady_peak_bytes=500000,worker_restore_peak_bytes=900000,
                     n_minus_one_tested=True,oom_kill_delta=0,required_memory_events_present=True,
                     **dict.fromkeys(EVIDENCE,True))
    result=assess_resources(config(),dict(cpu_millicores=10000,memory_bytes=20000000),observation)
    assert result["verdict"]=="PASS"
    observation["worker_restore_peak_bytes"]=1100000
    assert assess_resources(config(),dict(cpu_millicores=10000,memory_bytes=20000000),observation)["verdict"]=="FAIL"


@pytest.mark.parametrize('field',EVIDENCE)
def test_memory_only_cannot_substitute_complete_resource_evidence(field):
    observation=dict(worker_steady_peak_bytes=500000,worker_restore_peak_bytes=900000,
        n_minus_one_tested=True,oom_kill_delta=0,required_memory_events_present=True,
        **dict.fromkeys(EVIDENCE,True))
    del observation[field]
    assert assess_resources(config(),dict(cpu_millicores=10000,memory_bytes=20000000),observation)['verdict']=='FAIL'


def test_missing_measurement_and_underprovision_refuse_qualification():
    report=assess_resources(config(),dict(cpu_millicores=1000,memory_bytes=1000),{})
    assert report["verdict"]=="FAIL"
    assert "cpu_reservation" in report["reasons"]
    assert "restore_measurement_missing" in report["reasons"]


def test_render_only_derived_limits_and_reject_nonfinite():
    limits=render_limits(config())
    assert "MemoryMax=1000000" in limits
    assert "CPUQuota=100%" in limits
    assert "ExecStart" not in limits
    assert "qmt" not in limits
    value=config();value["worker_memory_bytes"]=float("inf")
    with pytest.raises(ValueError): render_limits(value)
