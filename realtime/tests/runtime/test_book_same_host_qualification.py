from datetime import datetime
from pathlib import Path

import pytest

from scripts.verify import book_same_host_qualification as book

CANDIDATE = "a" * 40
RUN = "book-qualification-20261024"


def at(hour: int, minute: int = 0):
    return datetime.fromisoformat(f"2026-10-24T{hour:02}:{minute:02}:00+08:00")


def policy():
    return {
        "mode": "isolated-production-book-qualification",
        "production_machine_id": "production",
        "candidate_commit": CANDIDATE,
        "run_id": RUN,
        "rounds": 5,
        "stocks": 50,
        "partitions": 2,
        "replicas": 2,
        "interval_ns": 1_000_000,
        "mode_detail": "trace",
        "allowed_cpus": "64-70,160-166",
        "cpu_quota_cores": 14,
        "exclusive_cpu_partition": True,
        "cpu_partition_state": "isolated",
        "exclusive_slice_cgroup": book.EXCLUSIVE_SLICE_CGROUP,
        "not_before": "2026-10-24T15:35:00+08:00",
        "expires_at": "2026-10-24T19:00:00+08:00",
    }


def test_same_host_authorization_is_exact_and_time_bounded():
    book.policy_check(policy(), "production", at(15, 35), CANDIDATE, RUN)
    for when in (at(15, 34), at(23, 0)):
        with pytest.raises(book.QualificationDenied):
            book.policy_check(policy(), "production", when, CANDIDATE, RUN)
    for machine, candidate, run in (("other", CANDIDATE, RUN), ("production", "b" * 40, RUN),
                                     ("production", CANDIDATE, "other-run")):
        with pytest.raises(book.QualificationDenied):
            book.policy_check(policy(), machine, at(16), candidate, run)


def test_explicit_book_only_override_allows_authorized_protected_window():
    value = policy()
    value.update(allow_protected_window=True,
                 not_before="2026-10-24T10:00:00+08:00",
                 expires_at="2026-10-24T14:00:00+08:00")
    book.policy_check(value, "production", at(10, 30), CANDIDATE, RUN)
    value["allow_protected_window"] = False
    with pytest.raises(book.QualificationDenied, match="protected-window override"):
        book.policy_check(value, "production", at(10, 30), CANDIDATE, RUN)


def test_unbounded_or_wrong_scope_authorization_fails():
    cases = [("expires_at", "2026-10-25T01:00:00+08:00"), ("rounds", 4),
             ("stocks", 1000), ("partitions", 1), ("replicas", 1),
             ("interval_ns", 2_000_000), ("mode_detail", "off"),
             ("allowed_cpus", "64-70,160-165"), ("cpu_quota_cores", 13)]
    for key, value in cases:
        candidate = policy(); candidate[key] = value
        with pytest.raises(book.QualificationDenied):
            book.policy_check(candidate, "production", at(16), CANDIDATE, RUN)

    for key, value in (("exclusive_cpu_partition", False), ("cpu_partition_state", "root"),
                       ("exclusive_slice_cgroup", "/tradecore.slice")):
        candidate = policy(); candidate[key] = value
        with pytest.raises(book.QualificationDenied, match="exclusive cgroup"):
            book.policy_check(candidate, "production", at(16), CANDIDATE, RUN)


def resources():
    return {**book.RESOURCE_EXPECTATIONS, "CPUQuotaPerSecUSec": "14s",
            "AllowedCPUs": "64-70 160-166", "EffectiveCPUs": "64-70 160-166"}


def test_exact_sandbox_resources_required():
    book.resource_check(resources(), policy())
    for key, value in (("MemoryMax", "infinity"), ("CPUWeight", "10"),
                       ("CPUQuotaPerSecUSec", "3s"), ("AllowedCPUs", ""),
                       ("AllowedCPUs", "64-70,160-165"),
                       ("AllowedCPUs", "64-70,67-73"),
                       ("EffectiveCPUs", "0-31")):
        candidate = resources(); candidate[key] = value
        with pytest.raises(book.QualificationDenied):
            book.resource_check(candidate, policy())


def make_partition(tmp_path: Path, *, state="isolated", cpus="64-70,160-166",
                   extra_child=False) -> Path:
    root = tmp_path / "cgroup"
    parent = root / book.EXCLUSIVE_SLICE_CGROUP.lstrip("/")
    unit = parent / book.UNIT
    unit.mkdir(parents=True)
    (parent / "cpuset.cpus.partition").write_text(state, encoding="ascii")
    (parent / "cpuset.cpus").write_text(cpus, encoding="ascii")
    (parent / "cpuset.cpus.effective").write_text(cpus, encoding="ascii")
    if extra_child:
        (parent / "other.service").mkdir()
    return root


def test_real_isolated_partition_and_process_affinity_are_required(tmp_path):
    root = make_partition(tmp_path)
    membership = "0::" + book.EXCLUSIVE_SLICE_CGROUP + "/" + book.UNIT
    status = "Name:\tpython\nCpus_allowed_list:\t64-70,160-166\n"
    book.exclusive_partition_check(policy(), membership, status, root)

    cases = [
        (make_partition(tmp_path / "shared", state="root"), membership, status),
        (make_partition(tmp_path / "wrong", cpus="64-69,160-167"), membership, status),
        (make_partition(tmp_path / "other", extra_child=True), membership, status),
        (root, "0::/tradecore.slice/" + book.UNIT, status),
        (root, membership, status.replace("64-70,160-166", "0-13")),
    ]
    for cgroup_root, cgroup, process in cases:
        with pytest.raises(book.QualificationDenied):
            book.exclusive_partition_check(policy(), cgroup, process, cgroup_root)


def report(*, violations=0, late=0, verdict="PASS"):
    return {"candidate_commit": CANDIDATE, "functional_verdict": "PASS", "strict_verdict": verdict,
            "ledger": {"integrity_verdict": "PASS", "ge_1ms": violations, "samples": 150,
                       "max_ns": 900_000 if not violations else 1_100_000},
            "generator_late": late, "errors": []}


def test_five_clean_rounds_are_required_for_pass():
    value = book.summarize_reports(CANDIDATE, [report() for _ in range(5)])
    assert value["verdict"] == "PASS" and value["samples"] == 750 and value["g00_passed"] is False
    for rows in ([report() for _ in range(4)], [report(), report(violations=1), report(), report(), report()],
                 [report(), report(late=1), report(), report(), report()]):
        assert book.summarize_reports(CANDIDATE, rows)["verdict"] == "FAIL"
