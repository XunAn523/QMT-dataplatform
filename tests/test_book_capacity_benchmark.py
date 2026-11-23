import os

import pytest

from scripts.verify.benchmark_book_capacity import (
    _wait_for_schedule_deadline,
    dedicated_zmq_runtime,
    dedicated_cpu_plan,
    local_endpoint,
    run_case,
    synthetic_facts,
)


def test_absolute_schedule_wait_leaves_a_bounded_spin_guard():
    state={"now":0,"sleeps":[]}
    def clock():
        state["now"]+=100_000
        return state["now"]
    def sleeper(seconds):
        state["sleeps"].append(seconds)
        state["now"]+=int(seconds*10**9)
    lateness=_wait_for_schedule_deadline(10_000_000,clock=clock,sleeper=sleeper,
                                         spin_guard_ns=2_000_000)
    assert lateness==0
    assert state["sleeps"]==[0.0079]
    with pytest.raises(ValueError,match="schedule_deadline"):
        _wait_for_schedule_deadline(-1)


@pytest.mark.parametrize("endpoint",["tcp://192.168.251.1:26001","ws://localhost:26001","tcp://0.0.0.0:1","tcp://127.0.0.1:70000"])
def test_no_production_or_public_endpoint(endpoint):
    with pytest.raises(ValueError): local_endpoint(endpoint)


def test_synthetic_identity_and_hard_budgets():
    values=synthetic_facts(1000,1)
    assert len(values)==3000
    assert len({f.symbol for f in values})==1000
    assert len({f.source_sequence for f in values})==3000
    with pytest.raises(ValueError): synthetic_facts(1001)
    with pytest.raises(ValueError): run_case(values,partitions=9)


def test_real_loopback_pipeline_has_independent_accounting():
    report=run_case(synthetic_facts(2,1),partitions=2,replicas=1,interval_ns=10000000,max_seconds=30)
    assert report["scope"]=="actual_localhost_multiprocess_IPC_and_public_WS"
    assert report["production_operations"]=="none"
    assert report["functional_verdict"]=="PASS",report["errors"]
    assert report["ledger"]["integrity_verdict"]=="PASS"
    assert report["private_book_transport"]=="compact_binary_single_frame_v1"
    assert len(report["child_pids"])==4
    assert report["runtime_activation_allowed"] is False
    assert all(process["gc"]["gc_guard_active"] == 1 for process in report["processes"])
    assert all(process["gc"]["gc_automatic_enabled"] == 0 for process in report["processes"])
    assert report["readiness"] == {
        "protocol": "derived_book_preinitialize_v1",
        "all_children_prepared_before_input": True,
        "first_real_source_sequence": 1,
        "unmeasured_business_frames": 0,
    }
    assert all(process["initialization"]["prepared"] for process in report["processes"])
    assert all(process["initialization"]["business_state_mutated"] is False
               for process in report["processes"])
    assert all(p["exited"] for p in report["process_cleanup"])


def test_two_replicas_have_separate_processes_and_one_public_output():
    report=run_case(synthetic_facts(1,1),replicas=2,interval_ns=10000000,max_seconds=30)
    assert report["functional_verdict"]=="PASS",report["errors"]
    assert report["received_books"]==3
    assert report["ledger"]["expected_sends"]==3
    assert len(report["child_pids"])==4


@pytest.mark.skipif(os.name!="posix",reason="Unix IPC transport requires Linux")
def test_private_unix_ipc_uses_same_actual_public_ws_witness():
    report=run_case(synthetic_facts(1,1),replicas=2,transport="ipc",interval_ns=10000000,max_seconds=30)
    assert report["functional_verdict"]=="PASS",report["errors"]
    assert report["ledger"]["integrity_verdict"]=="PASS"
    assert report["transport"]=="ipc"


def test_direct_mode_avoids_router_only_for_single_partition():
    report=run_case(synthetic_facts(1,1),replicas=2,routing_mode="single_partition_direct",interval_ns=10000000,max_seconds=30)
    assert report["functional_verdict"]=="PASS",report["errors"]
    assert report["ledger"]["integrity_verdict"]=="PASS"
    assert len(report["child_pids"])==3
    with pytest.raises(ValueError,match="one_partition"):
        run_case(synthetic_facts(1,1),partitions=2,routing_mode="single_partition_direct")


def test_dedicated_cpu_plan_reserves_generator_and_io_pairs():
    available={8,9,10,11,12,13,14,15}
    topology={8:"a",12:"a",9:"b",13:"b",10:"c",14:"c",11:"d",15:"d"}
    plan=dedicated_cpu_plan(3,available=available,topology=topology)
    assert plan["generator"]==[8,12]
    assert plan["children"]==[[9,13],[10,14],[11,15]]
    assert len({cpu for pair in plan["physical_core_pairs"] for cpu in pair})==8
    with pytest.raises(ValueError,match="capacity"):
        dedicated_cpu_plan(3,available={8,9,10},topology={8:"a",9:"b",10:"c"})
    with pytest.raises(ValueError,match="threads"):
        dedicated_cpu_plan(3,available=set(range(16)),cpus_per_child=1)


@pytest.mark.skipif(os.name!="posix",reason="Linux thread affinity required")
def test_dedicated_zmq_runtime_separates_main_and_io_siblings():
    original=set(os.sched_getaffinity(0))
    pair=sorted(original)[:2]
    if len(pair)<2: pytest.skip("two CPUs required")
    os.sched_setaffinity(0,pair)
    try:
        with dedicated_zmq_runtime(pair) as (context,plan):
            assert context is not None
            assert plan==dict(pinned=True,main_cpu=pair[0],io_cpu=pair[1],io_threads=1,
                              main_affinity=[pair[0]])
            assert os.sched_getaffinity(0)=={pair[0]}
        assert os.sched_getaffinity(0)==set(pair)
    finally:
        os.sched_setaffinity(0,original)
