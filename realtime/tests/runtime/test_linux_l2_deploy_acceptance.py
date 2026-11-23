from __future__ import annotations

from scripts.verify.benchmark_linux_l2_deploy_acceptance import run
from scripts.verify.benchmark_linux_l2_deploy_acceptance import _write
from scripts.verify.verify_linux_l2_activation import (
    LinuxL2ActivationError,
    verify,
    verify_multiprocess,
)
import pytest


def test_small_linux_l2_deployability_gate_covers_cardinality_and_faults() -> None:
    report = run(
        symbols=32,
        samples=128,
        warmup=16,
        fault_pairs=16,
        minimum_callbacks_per_second=1,
        release_commit="a" * 40,
    )
    # This is a structural smoke test, not target-host performance evidence.
    # A developer machine may legitimately fail the unchanged latency limits.
    assert report["passed"] == bool(report["internal_fit"]["pass"] and report["capacity_fault"]["pass"] and report["internal_fit"]["measured_callbacks_per_second"] >= 1)
    assert report["internal_fit"]["integrity"]["outputs"] == 128
    assert report["internal_fit"]["integrity"]["sequence_errors"] == 0
    assert report["sdk_invoked"] is False
    assert report["release_commit"] == "a" * 40
    assert report["internal_fit"]["symbols"] == 32
    assert report["capacity_fault"]["integrity"]["feeds_covered"] == [
        "l1_tick",
        "l2_quote",
        "l2_order",
        "l2_transaction",
    ]


def synthetic_gate_fixture(commit="b" * 40):
    """Synthetic validator input ONLY; never target-host measured evidence."""
    return {
        'version': 'linux_l2_deploy_acceptance.v2', 'release_commit': commit,
        'passed': True, 'sdk_invoked': False, 'production_network_used': False,
        'scope': {'symbols': 6000, 'samples': 24000, 'fault_pairs': 1000, 'minimum_callbacks_per_second': 1000},
        'internal_fit': {
            'pass': True, 'sdk_invoked': False, 'public_websocket_included': False,
            'symbols': 6000, 'samples': 24000, 'measured_callbacks_per_second': 1000,
            'callback_raw_zmq_normalize_fit_l2_zmq': {'samples': 24000, 'p99_ns': 1000000, 'p999_ns': 1000000, 'max_ns': 2000000},
            'callback_to_raw_enqueued': {'samples': 24000, 'max_ns': 2000000},
            'worker_stage_latency': {'total_ns': {'samples': 24000, 'max_ns': 1000000}},
            'gc_policy': {'automatic_cyclic_gc_disabled': True, **{f'generation_{g}_collections_during_measurement': 0 for g in range(3)}},
            'integrity': {'outputs': 24000, 'sequence_errors': 0, 'worker_errors': []},
        },
        'capacity_fault': {
            'pass': True, 'sdk_invoked': False,
            'faults': {'one_l2_replica_stopped': True, 'slow_consumer_isolated': True},
            'integrity': {'accepted': 4000, 'raw': 4000, 'l2': 2000, 'bar': 1000,
                'feeds_covered': ['l1_tick', 'l2_quote', 'l2_order', 'l2_transaction'],
                'snapshot_and_delta_covered': True, 'worker_errors': []},
        },
    }


def test_target_activation_gate_is_commit_and_sha_bound(tmp_path) -> None:
    report = synthetic_gate_fixture()
    path = tmp_path / "acceptance.json"
    _write(path, report)
    accepted = verify(path, "b" * 40)
    assert accepted["release_commit"] == "b" * 40
    with pytest.raises(LinuxL2ActivationError, match="gates"):
        verify(path, "c" * 40)
    path.write_bytes(path.read_bytes()+b' ')
    with pytest.raises(LinuxL2ActivationError, match="SHA-256"):
        verify(path, 'b'*40)


def test_target_activation_gate_rejects_a_single_internal_latency_spike(tmp_path) -> None:
    report = synthetic_gate_fixture('e'*40)
    report["internal_fit"]["callback_raw_zmq_normalize_fit_l2_zmq"][
        "max_ns"
    ] = 2_000_001
    path = tmp_path / "acceptance.json"
    _write(path, report)

    with pytest.raises(LinuxL2ActivationError, match="gates"):
        verify(path, "e" * 40)


@pytest.mark.parametrize('field', ['p99_ns', 'p999_ns', 'max_ns'])
def test_target_gate_rejects_one_ns_over_each_limit(tmp_path, field):
    report=synthetic_gate_fixture()
    report['internal_fit']['callback_raw_zmq_normalize_fit_l2_zmq'][field]+=1
    path=tmp_path/'synthetic.json';_write(path,report)
    with pytest.raises(LinuxL2ActivationError, match='gates'):
        verify(path,'b'*40)


@pytest.mark.parametrize('field', ['symbols', 'samples'])
def test_scope_cannot_inflate_actual_measurement(tmp_path, field):
    report=synthetic_gate_fixture();report['internal_fit'][field]=32
    path=tmp_path/'synthetic.json';_write(path,report)
    with pytest.raises(LinuxL2ActivationError, match='gates'):
        verify(path,'b'*40)


def test_target_activation_gate_requires_signed_multiprocess_ws_faults(tmp_path) -> None:
    report = {
        "acceptance": "qmt-stage7-linux-multiprocess-ws-replacement",
        "commit": "d" * 40,
        "passed": True,
        "sdk_invoked": False,
        "integrity": {"accepted": 64, "raw": 64, "l2": 32, "bar": 16},
        "faults": {
            "l2_primary_stopped": True,
            "l2_primary_restarted": True,
            "checkpoint_stopped": True,
            "checkpoint_restarted": True,
            "gateway_primary_stopped": True,
            "gateway_primary_restarted": True,
        },
        "internal_fit_p99_ns": 5_000_000,
        "slow_consumer_resync": 1,
    }
    path = tmp_path / "multiprocess.json"
    _write(path, report)
    assert verify_multiprocess(path, "d" * 40)["passed"] is True
    report["faults"]["gateway_primary_restarted"] = False
    _write(path, report)
    with pytest.raises(LinuxL2ActivationError, match="multi-process"):
        verify_multiprocess(path, "d" * 40)
