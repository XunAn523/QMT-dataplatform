"""Derived Book resource planning; never installs limits or changes a service."""
from realtime.runtime.book_capacity import integer


FIELDS=frozenset(("partitions","replicas","worker_cpu_millicores","worker_memory_bytes",
    "router_cpu_millicores","router_memory_bytes","gateway_cpu_millicores","gateway_memory_bytes",
    "recovery_cpu_millicores","recovery_memory_bytes","protected_cpu_millicores","protected_memory_bytes",
    "tasks_max","limit_nofile","io_weight","max_connections","connection_queue_bytes"))

RESOURCE_EVIDENCE=frozenset(("complete_process_tree","pid_generations_stable",
    "required_cpu_stat_present","required_pressure_present","required_fd_tasks_present",
    "required_network_present","all_queues_within_budget","memory_growth_bounded"))


def validate(value):
    if not isinstance(value,dict) or set(value)!=FIELDS: raise ValueError("complete_book_resource_budget_required")
    for name,number in value.items(): integer(number,name,minimum=1)
    if value["partitions"]>1024 or value["replicas"]!=2 or value["max_connections"]>1024:
        raise ValueError("book_resource_topology")
    if value["tasks_max"]>4096 or value["limit_nofile"]>65536 or value["io_weight"]>10000:
        raise ValueError("book_resource_system_limit")
    if value["connection_queue_bytes"]>64*1024**2 or value["max_connections"]*value["connection_queue_bytes"]>2*1024**3:
        raise ValueError("book_resource_queue_budget")


def assess_resources(budget,machine,observations):
    validate(budget)
    if not isinstance(machine,dict) or set(machine)!={"cpu_millicores","memory_bytes"}:
        raise ValueError("machine_budget_required")
    for name,value in machine.items(): integer(value,name,minimum=1)
    if not isinstance(observations,dict): raise ValueError("resource_observation_required")
    copies=budget["partitions"]*budget["replicas"]
    cpu=copies*budget["worker_cpu_millicores"]+sum(budget[name] for name in (
        "router_cpu_millicores","gateway_cpu_millicores","recovery_cpu_millicores","protected_cpu_millicores"))
    memory=copies*budget["worker_memory_bytes"]+sum(budget[name] for name in (
        "router_memory_bytes","gateway_memory_bytes","recovery_memory_bytes","protected_memory_bytes"))
    memory+=budget["max_connections"]*budget["connection_queue_bytes"]
    reasons=[]
    if cpu>machine["cpu_millicores"]: reasons.append("cpu_reservation")
    if memory>machine["memory_bytes"]: reasons.append("memory_reservation")
    for key,label in (("worker_steady_peak_bytes","steady"),("worker_restore_peak_bytes","restore")):
        value=observations.get(key)
        if type(value) is not int or value<=0: reasons.append(label+"_measurement_missing")
        elif value>budget["worker_memory_bytes"]: reasons.append(label+"_memory_limit")
    if observations.get("n_minus_one_tested") is not True: reasons.append("n_minus_one_unverified")
    if type(observations.get("oom_kill_delta")) is not int or observations["oom_kill_delta"]!=0:
        reasons.append("oom_delta_missing_or_nonzero")
    if observations.get("required_memory_events_present") is not True: reasons.append("memory_events_missing")
    for name in sorted(RESOURCE_EVIDENCE):
        if observations.get(name) is not True: reasons.append(name+"_missing_or_failed")
    return dict(schema="book-resource-assessment.v1",verdict="FAIL" if reasons else "PASS",reasons=reasons,
                cpu_reserved_millicores=cpu,memory_reserved_bytes=memory,
                required_evidence=sorted(RESOURCE_EVIDENCE),
                deployment_allowed=False,scope="single_host_derived_plus_protected_and_recovery_reserves",
                latency_verdict="UNVERIFIED",multi_host_clock_verdict="UNVERIFIED")


def render_limits(budget):
    validate(budget)
    cpu=budget["worker_cpu_millicores"]/10
    return ("[Service]\n"+f"CPUQuota={cpu:g}%\nMemoryMax={budget['worker_memory_bytes']}\n"
            +f"TasksMax={budget['tasks_max']}\nLimitNOFILE={budget['limit_nofile']}\nIOWeight={budget['io_weight']}\n")
