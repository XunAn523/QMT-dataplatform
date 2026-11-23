#!/usr/bin/env python3
"""Periodic, read-only production evidence for the realtime deployment."""

from __future__ import annotations

import argparse
import base64
import hashlib
import json
import math
import os
import re
import subprocess
import sys
import tempfile
import time
import urllib.request
from datetime import datetime, timezone
from pathlib import Path
from typing import Mapping


UNITS = (
    "data-platform-realtime-archive-worker.service",
    "data-platform-realtime-checkpoint-worker.service",
    "data-platform-realtime-compat-writer.service",
    "data-platform-realtime-metrics-worker.service",
    "data-platform-realtime-l2-worker-replica.service",
    "data-platform-realtime-l2-worker.service",
    "data-platform-realtime-bar-worker-replica.service",
    "data-platform-realtime-bar-worker.service",
    "data-platform-realtime-raw-worker.service",
    "data-platform-realtime-ws-gateway-replica.service",
    "data-platform-realtime-ws-gateway.service",
    "data-platform-realtime-legacy-gateway-replica.service",
    "data-platform-realtime-legacy-gateway.service",
    "data-platform-realtime-legacy-api-replica.service",
    "data-platform-realtime-legacy-api.service",
    "data-platform-realtime-legacy-factor-api-replica.service",
    "data-platform-realtime-legacy-factor-api.service",
    "data-platform-realtime-legacy-parquet-writer.service",
    "data-platform-realtime-fitted-gateway-replica.service",
    "data-platform-realtime-fitted-gateway.service",
    "data-platform-realtime-qmt-datacenter.service",
    "data-platform-realtime-qmt-source.service",
)
ORIGINAL_GATEWAY_UNITS = tuple(
    f'data-platform-original-{route}-{replica}.service'
    for route in ('quote', 'l2quote', 'order', 'transaction') for replica in range(2)
)
STREAM_GATEWAY_UNITS = tuple(
    f'data-platform-stream-{route}-{replica}.service'
    for route in ('raw', 'book', 'bars') for replica in range(2)
)
MONITORED_UNITS = (*UNITS, *ORIGINAL_GATEWAY_UNITS, *STREAM_GATEWAY_UNITS,
                   'data-platform-realtime-cold-query.service')
COMPONENT_RELEASE_MARKER = Path('/etc/data-platform/realtime/component-release-profile.json')
HEALTH_UNITS = (
    'data-platform-realtime-ws-gateway.service',
    'data-platform-realtime-ws-gateway-replica.service',
    'data-platform-realtime-legacy-gateway.service',
    'data-platform-realtime-legacy-gateway-replica.service',
)
HEALTH_PORTS = (28765, 28766, 28767, 28768)
LEGACY_GATEWAY_UNITS = frozenset({
    "data-platform-realtime-legacy-gateway.service",
    "data-platform-realtime-legacy-gateway-replica.service",
})
LEGACY_GATEWAY_PORTS = frozenset({28767, 28768})
LEGACY_GATEWAY_RELEASE_MARKER = Path(
    "/etc/data-platform/realtime/legacy-gateway-release-commit"
)
LEGACY_WS_PROBE = Path("/usr/local/libexec/data-platform-original-poller-ws-probe.py")
SPLIT_RELEASE_MARKER = Path('/etc/data-platform/realtime/split-component-releases.json')
ORIGINAL_ISOLATION_MARKER = Path("/etc/data-platform/realtime/original-ws-isolation.json")
HOT_ROLE_RELEASE_MARKER = Path("/etc/data-platform/realtime/hot-role-releases.json")
HTTP_COMPAT_RELEASE_MARKER = Path("/etc/data-platform/realtime/http-compat-releases.json")
HTTP_COMPAT_UNITS = frozenset(f"data-platform-realtime-{role}.service" for role in
                            ("compat-writer", "legacy-api", "legacy-api-replica"))
COLD_QUERY_RELEASE_MARKER = Path("/etc/data-platform/realtime/cold-query-release.json")
HOT_ROLE_UNITS = frozenset(
    f"data-platform-realtime-{role}{replica}.service"
    for role, replicas in (("l2-worker", ("", "-replica")),
                           ("bar-worker", ("", "-replica")), ("raw-worker", ("",)))
    for replica in replicas
)


def validate_hot_role_releases(value):
    """Only explicitly deployed hot workers may differ from the core baseline."""
    if not isinstance(value, dict) or set(value) != HOT_ROLE_UNITS:
        raise ValueError("hot-role release manifest must identify exactly five workers")
    if any(not isinstance(v, str) or not re.fullmatch(r"[0-9a-f]{40}", v) for v in value.values()):
        raise ValueError("hot-role releases require full commit IDs")
    return value


def validate_http_compat_releases(value):
    if not isinstance(value, dict) or set(value) != HTTP_COMPAT_UNITS:
        raise ValueError("HTTP compatibility manifest must identify exactly three components")
    if any(not isinstance(v, str) or not re.fullmatch(r"[0-9a-f]{40}", v) for v in value.values()):
        raise ValueError("HTTP compatibility releases require full commit IDs")
    return value


def validate_component_releases(value: object) -> dict[str, str]:
    """An explicit complete profile is the authority, never the observed release."""
    if (not isinstance(value, dict)
            or set(value) != {'version', 'profile_id', 'components'}
            or value.get('version') != 'realtime-component-releases.v1'
            or not isinstance(value.get('profile_id'), str)
            or not re.fullmatch(r'[A-Za-z0-9][A-Za-z0-9._-]{0,127}', value['profile_id'])):
        raise ValueError('invalid component release profile schema or identity')
    components = value['components']
    if not isinstance(components, dict) or set(components) != set(MONITORED_UNITS):
        raise ValueError('component profile must identify exactly all 37 monitored units')
    if any(not isinstance(sha, str) or not re.fullmatch(r'[0-9a-f]{40}', sha)
           for sha in components.values()):
        raise ValueError('component profile requires full Git SHA for every unit')
    return dict(components)


def component_release_check(expected: dict[str, str], actual: dict[str, str | None]) -> dict:
    unknown = sorted(set(actual) - set(expected))
    missing = sorted(unit for unit in expected if not actual.get(unit))
    mismatched = {unit: {'expected': sha, 'actual': actual[unit]}
                  for unit, sha in expected.items() if actual.get(unit) and actual[unit] != sha}
    status = 'FAIL' if unknown or mismatched else 'UNVERIFIED' if missing else 'PASS'
    return dict(status=status, unknown_units=unknown, missing_units=missing,
                mismatched_units=mismatched, checked_units=len(expected))

REQUIRED_PORTS = (8086, 8087, 26001, *HEALTH_PORTS, 9108)
COLD_CHAIN_RELEASE_UNITS = frozenset(
    {"data-platform-realtime-legacy-parquet-writer.service"}
)
METRIC = re.compile(r"^([a-zA-Z_:][a-zA-Z0-9_:]*)(?:\{([^}]*)\})?\s+([-+0-9.eE]+)$")
LATENCY_CONTRACT = 'internal-latency-20261015-v2'
INTERNAL_P99_LIMIT_NS = 1_000_000


def _sha256(value: bytes) -> str:
    return hashlib.sha256(value).hexdigest()


def _canonical(value: object) -> bytes:
    return json.dumps(value, sort_keys=True, separators=(",", ":")).encode()


def _http(url: str) -> bytes:
    with urllib.request.urlopen(url, timeout=3) as response:  # noqa: S310
        if response.status != 200:
            raise RuntimeError(f"unexpected HTTP status for {url}")
        return response.read()


def _original_poller_ws_ready() -> bool:
    probe = Path(__file__).with_name('probe_split_originals.py') if SPLIT_RELEASE_MARKER.is_file() else LEGACY_WS_PROBE
    if not probe.is_file():
        return False
    try:
        public_args=[]
        from realtime.public_gateway_monitor import MARKER as public_marker,validate_marker
        if public_marker.is_file():
            public=validate_marker(json.loads(public_marker.read_bytes()))
            public_args=['--l1-port',str(public['ports']['l1_raw']),'--l2-port',str(public['ports']['l2_raw'])]
        result = subprocess.run(
            (
                "/opt/data-platform/venv-realtime-core/bin/python",
                str(probe),
                "--host", "192.168.251.1", "--port", "26001",
                *public_args,
            ),
            timeout=15,
            capture_output=True,
            check=False,
        )
    except (OSError, subprocess.TimeoutExpired):
        return False
    return result.returncode == 0


def _unit_snapshot(unit_names=UNITS) -> dict[str, dict[str, str]]:
    result: dict[str, dict[str, str]] = {}
    for unit in unit_names:
        output = subprocess.run(
            (
                "systemctl",
                "show",
                unit,
                "--property=ActiveState,SubState,MainPID,NRestarts,MemoryCurrent,MemoryMax,ExecMainStartTimestampMonotonic",
            ),
            check=True,
            capture_output=True,
            text=True,
        ).stdout
        result[unit] = dict(line.split("=", 1) for line in output.splitlines())
    return result


def _process_release(pid: int) -> str | None:
    fields = Path(f"/proc/{pid}/environ").read_bytes().split(b"\0")
    prefix = b"DATA_PLATFORM_REALTIME_RELEASE_COMMIT="
    values = [field[len(prefix) :].decode() for field in fields if field.startswith(prefix)]
    return values[0] if len(values) == 1 else None


def _listeners() -> set[int]:
    output = subprocess.run(
        ("ss", "-ltnH"), check=True, capture_output=True, text=True
    ).stdout
    ports: set[int] = set()
    for line in output.splitlines():
        local = line.split()[3]
        try:
            ports.add(int(local.rsplit(":", 1)[1]))
        except (IndexError, ValueError):
            continue
    return ports


def _slice_memory() -> tuple[int, int]:
    output = subprocess.run(
        (
            "systemctl",
            "show",
            "data-platform-realtime.slice",
            "--property=MemoryCurrent,MemoryMax",
        ),
        check=True,
        capture_output=True,
        text=True,
    ).stdout
    values = dict(line.split("=", 1) for line in output.splitlines())
    try:
        current = int(values["MemoryCurrent"])
        maximum = int(values["MemoryMax"])
    except (KeyError, ValueError) as error:
        raise RuntimeError("realtime slice memory accounting is unavailable") from error
    if current < 0 or maximum <= 0:
        raise RuntimeError("realtime slice memory accounting is invalid")
    return current, maximum


def _metrics(payload: str | None = None) -> dict[str, list[float]]:
    values: dict[str, list[float]] = {}
    if payload is None:
        payload = _http("http://127.0.0.1:9108/metrics").decode()
    for line in payload.splitlines():
        match = METRIC.fullmatch(line)
        if match is not None:
            values.setdefault(match.group(1), []).append(float(match.group(3)))
    return values


def component_input_gap(payload, previous, *, units, releases, boot_id):
    from realtime.split_runtime.gap_attribution import input_gap_window, process_metric_binding
    bindings={};duplicates=set()
    for unit,state in units.items():
        item=process_metric_binding(unit,state,releases.get(unit),boot_id)
        if item is not None:
            key=item['series']
            if key in bindings:duplicates.add(key)
            bindings[key]=item['identity']
    for key in duplicates:bindings.pop(key,None)
    return input_gap_window(payload,previous,bindings=bindings)


def callback_fit_window(payload: str, previous: dict | None, *, identity: dict, minimum_replicas: int = 1) -> dict:
    """Classify exact per-replica counter deltas, never worker-only quantiles."""
    names = ('samples_total', 'over_500us_total', 'over_1ms_total',
             'over_2ms_total', 'timestamp_missing_total')
    prefix = 'data_platform_realtime_callback_fit_e2e_'
    current = {}
    for line in payload.splitlines():
        match = METRIC.fullmatch(line)
        if match and match.group(1).startswith(prefix) and 'role="l2-worker"' in (match.group(2) or ''):
            name = match.group(1)[len(prefix):]
            if name in names:
                current.setdefault(match.group(2), {})[name] = float(match.group(3))
    result = dict(status='UNVERIFIED', reason='no_previous_window',
                  measurement='qmt_callback_to_fitted_publish_monotonic',
                  contract=LATENCY_CONTRACT,
                  p99_limit_ns=INTERNAL_P99_LIMIT_NS, minimum_samples_per_replica=100,
                  counters=current, identity=identity, per_replica={})
    if not current or any(set(v) != set(names) for v in current.values()):
        return {**result, 'reason': 'missing_metrics'}
    if type(minimum_replicas) is not int or minimum_replicas < 1 or len(current) < minimum_replicas:
        return {**result, 'reason': 'missing_replica_metrics'}
    if not identity:
        return {**result, 'reason': 'missing_process_identity'}
    if previous is None:
        return result
    if previous.get('identity') != identity or set(previous.get('counters', {})) != set(current):
        return {**result, 'reason': 'process_or_replica_changed'}
    prior = previous['counters']
    for replica, counters in current.items():
        if set(prior[replica]) != set(names):
            return {**result, 'reason': 'missing_previous_metrics'}
        delta = {n: counters[n] - prior[replica][n] for n in names}
        if any(not (v >= 0 and v.is_integer()) for v in delta.values()):
            return {**result, 'reason': 'counter_reset_or_invalid'}
        delta = {k: int(v) for k, v in delta.items()}
        result['per_replica'][replica] = delta
    if any(v['timestamp_missing_total'] for v in result['per_replica'].values()):
        return {**result, 'status': 'FAIL', 'reason': 'timestamp_missing'}
    if any(v['samples_total'] == 0 for v in result['per_replica'].values()):
        return {**result, 'reason': 'no_new_samples'}
    if any(not (v['over_2ms_total'] <= v['over_1ms_total'] <= v['over_500us_total'] <= v['samples_total'])
           for v in result['per_replica'].values()):
        return {**result, 'status': 'FAIL', 'reason': 'invalid_threshold_counters'}
    failed = any(v['over_1ms_total'] > v['samples_total'] // 100
                 for v in result['per_replica'].values())
    if not failed and any(v['samples_total'] < 100 for v in result['per_replica'].values()):
        return {**result, 'reason': 'insufficient_samples'}
    return {**result, 'status': 'FAIL' if failed else 'PASS',
            'reason': 'p99_over_1ms' if failed else 'window_p99_bounded'}


def worker_processing_window(payload: str, previous: dict | None, *, identity: dict, minimum_replicas: int = 1) -> dict:
    """Qualify lifetime worker quantiles with fresh same-generation sample deltas.

    The deployed workers do not export histogram buckets. Subtracting quantiles
    would invent a window P99, so keep the quantile scope explicit.
    """
    prefix = 'data_platform_realtime_internal_fit_total_latency_'
    current = {}
    for line in payload.splitlines():
        match = METRIC.fullmatch(line)
        if match and match.group(1).startswith(prefix) and 'role="l2-worker"' in (match.group(2) or ''):
            name = match.group(1)[len(prefix):]
            if name in {'samples_total', 'p99_ns'}:
                current.setdefault(match.group(2), {})[name] = float(match.group(3))
    result = dict(status='UNVERIFIED', reason='no_previous_window',
                  measurement='worker_processing_only', quantile_scope='process_lifetime',
                  contract=LATENCY_CONTRACT, p99_limit_ns=INTERNAL_P99_LIMIT_NS,
                  minimum_new_samples_per_replica=100, counters=current, identity=identity,
                  per_replica={})
    if not current or any(set(v) != {'samples_total', 'p99_ns'} for v in current.values()):
        return {**result, 'reason': 'missing_metrics'}
    if type(minimum_replicas) is not int or minimum_replicas < 1 or len(current) < minimum_replicas:
        return {**result, 'reason': 'missing_replica_metrics'}
    if not identity:
        return {**result, 'reason': 'missing_process_identity'}
    if any(not math.isfinite(v) or v < 0 or not v.is_integer()
           for item in current.values() for v in item.values()):
        return {**result, 'reason': 'invalid_metrics'}
    if previous is None:
        return result
    prior = previous.get('counters', {})
    if previous.get('identity') != identity or set(prior) != set(current):
        return {**result, 'reason': 'process_or_replica_changed'}
    for replica, values in current.items():
        old = prior[replica].get('samples_total')
        if not isinstance(old, (int, float)) or not math.isfinite(old) or old < 0 or values['samples_total'] < old:
            return {**result, 'reason': 'counter_reset_or_invalid'}
        result['per_replica'][replica] = dict(
            new_samples=int(values['samples_total'] - old),
            lifetime_samples=int(values['samples_total']), p99_ns=int(values['p99_ns']))
    if any(v['new_samples'] == 0 for v in result['per_replica'].values()):
        return {**result, 'reason': 'no_new_samples'}
    if any(v['new_samples'] < 100 for v in result['per_replica'].values()):
        return {**result, 'reason': 'insufficient_samples'}
    failed = any(v['p99_ns'] > INTERNAL_P99_LIMIT_NS for v in result['per_replica'].values())
    return {**result, 'status': 'FAIL' if failed else 'PASS',
            'reason': 'lifetime_p99_over_1ms' if failed else 'fresh_lifetime_p99_bounded'}


def worker_processing_strict_window(payload: str, previous: dict | None, *, identity: dict) -> dict:
    """Exact new-message gate: equality at 1 ms fails; no P99 substitution."""
    prefix = 'data_platform_realtime_worker_processing_'
    current = {}
    for line in payload.splitlines():
        match = METRIC.fullmatch(line)
        if match and match.group(1).startswith(prefix) and 'role="l2-worker"' in (match.group(2) or ''):
            name = match.group(1)[len(prefix):]
            if name in {'samples_total', 'ge_1ms_total'}:
                current.setdefault(match.group(2), {})[name] = float(match.group(3))
    result = dict(status='UNVERIFIED', reason='no_previous_window',
                  contract='worker-every-message-lt-1ms-v1', comparison='elapsed_ns < 1000000',
                  measurement='worker_processing_only', counters=current, identity=identity,
                  minimum_new_samples_per_replica=100, per_replica={})
    if not current or any(set(v) != {'samples_total', 'ge_1ms_total'} for v in current.values()):
        return {**result, 'reason': 'missing_metrics'}
    if len(current) != 2:
        return {**result, 'reason': 'missing_replica_metrics'}
    if not identity:
        return {**result, 'reason': 'missing_process_identity'}
    if any(not math.isfinite(v) or v < 0 or not v.is_integer()
           for item in current.values() for v in item.values()) or any(
               v['ge_1ms_total'] > v['samples_total'] for v in current.values()):
        return {**result, 'reason': 'invalid_metrics'}
    if previous is None:
        return result
    prior = previous.get('counters', {})
    if previous.get('identity') != identity or set(prior) != set(current):
        return {**result, 'reason': 'process_or_replica_changed'}
    for replica, values in current.items():
        old = prior[replica]
        if not isinstance(old, dict) or set(old) != set(values) or any(
                type(old.get(k)) not in (int, float) or not math.isfinite(old[k])
                or old[k] < 0 or values[k] < old[k] for k in values):
            return {**result, 'reason': 'counter_reset_or_invalid'}
        count = int(values['samples_total'] - old['samples_total'])
        violations = int(values['ge_1ms_total'] - old['ge_1ms_total'])
        if violations > count:
            return {**result, 'reason': 'counter_reset_or_invalid'}
        result['per_replica'][replica] = dict(new_samples=count, ge_1ms=violations)
    if any(v['ge_1ms'] for v in result['per_replica'].values()):
        return {**result, 'status': 'FAIL', 'reason': 'message_at_or_above_1ms'}
    if any(v['new_samples'] == 0 for v in result['per_replica'].values()):
        return {**result, 'reason': 'no_new_samples'}
    if any(v['new_samples'] < 100 for v in result['per_replica'].values()):
        return {**result, 'reason': 'insufficient_samples'}
    return {**result, 'status': 'PASS', 'reason': 'all_new_messages_below_1ms'}


def derived_queue_diagnostics(
    payload: str,
    previous: dict | None = None,
    *,
    identity: dict | None = None,
    minimum_gateway_replicas: int = 6,
    minimum_worker_replicas: int = 2,
) -> dict:
    """Capture derived queue pressure without turning a weekend snapshot into a market PASS."""
    queue_prefix = 'data_platform_realtime_consumer_queue_'
    queue_names = {
        'capacity', 'consumed_active_total', 'depth', 'overflow_active_total',
        'peak', 'published_active_total', 'resync_total',
    }
    wait_prefix = 'data_platform_realtime_raw_queue_wait_latency_'
    wait_names = {'samples_total', 'p50_ns', 'p95_ns', 'p99_ns', 'p999_ns', 'max_ns'}
    queues: dict[str, dict[str, float]] = {}
    resyncs: dict[str, float] = {}
    waits: dict[str, dict[str, float]] = {}
    for line in payload.splitlines():
        match = METRIC.fullmatch(line)
        if match is None:
            continue
        name, labels, value = match.group(1), match.group(2) or '', float(match.group(3))
        if name.startswith(queue_prefix) and 'role="ws-gateway"' in labels:
            field = name[len(queue_prefix):]
            if field in queue_names:
                queues.setdefault(labels, {})[field] = value
        elif (name == 'data_platform_realtime_consumer_resync_total'
              and 'role="ws-gateway"' in labels):
            resyncs[labels] = value
        elif name.startswith(wait_prefix) and 'role="l2-worker"' in labels:
            field = name[len(wait_prefix):]
            if field in wait_names:
                waits.setdefault(labels, {})[field] = value
    for labels, values in queues.items():
        if labels in resyncs:
            values['resync_total'] = resyncs[labels]

    def valid(values: dict[str, float], names: set[str]) -> bool:
        return (set(values) == names and all(math.isfinite(value) and value >= 0
                                             and value.is_integer() for value in values.values()))

    queue_complete = (len(queues) >= minimum_gateway_replicas
                      and all(valid(values, queue_names) for values in queues.values()))
    wait_complete = (len(waits) >= minimum_worker_replicas
                     and all(valid(values, wait_names) for values in waits.values()))
    queue_pressure = any(
        values.get('overflow_active_total', 0) > 0
        or values.get('depth', 0) > values.get('capacity', 0)
        for values in queues.values()
    ) if queue_complete else False
    queue_summary = dict(
        availability='AVAILABLE' if queue_complete else 'UNVERIFIED',
        reason=('pressure_detected' if queue_pressure else 'snapshot_clear')
               if queue_complete else 'missing_or_invalid_metrics',
        pressure_status='DETECTED' if queue_pressure else 'CLEAR' if queue_complete else 'UNVERIFIED',
        replica_count=len(queues),
        depth_total=int(sum(values.get('depth', 0) for values in queues.values())),
        capacity_total=int(sum(values.get('capacity', 0) for values in queues.values())),
        overflow_active_total=int(sum(values.get('overflow_active_total', 0)
                                      for values in queues.values())),
        lifetime_peak_max=int(max((values.get('peak', 0) for values in queues.values()), default=0)),
        per_replica=queues,
    )
    wait_samples = int(sum(values.get('samples_total', 0) for values in waits.values()))
    wait_summary = dict(
        availability='AVAILABLE' if wait_complete else 'UNVERIFIED',
        reason=('samples_observed' if wait_samples else 'no_samples')
               if wait_complete else 'missing_or_invalid_metrics',
        sample_state='NONEMPTY' if wait_complete and wait_samples else 'EMPTY' if wait_complete else 'UNVERIFIED',
        replica_count=len(waits), samples_total=wait_samples, per_replica=waits,
        quantile_scope='process_lifetime',
    )
    window = dict(status='UNVERIFIED', reason='no_previous_window', identity=identity,
                  consumer_resync_total_delta=None, raw_queue_wait_samples_delta=None,
                  per_replica={})
    if not queue_complete or not wait_complete:
        window['reason'] = 'missing_or_invalid_metrics'
    elif not identity:
        window['reason'] = 'missing_process_identity'
    elif previous is not None:
        prior_queues = previous.get('consumer_queue', {}).get('per_replica', {})
        prior_waits = previous.get('raw_queue_wait', {}).get('per_replica', {})
        if previous.get('identity') != identity:
            window['reason'] = 'process_identity_changed'
        elif set(prior_queues) != set(queues) or set(prior_waits) != set(waits):
            window['reason'] = 'replica_set_changed'
        else:
            reset = False
            resync_delta = 0
            wait_delta = 0
            for replica, values in queues.items():
                old = prior_queues[replica].get('resync_total')
                current = values['resync_total']
                if not isinstance(old, (int, float)) or current < old:
                    reset = True
                    break
                delta = int(current - old)
                resync_delta += delta
                window['per_replica'].setdefault(replica, {})['consumer_resync_total_delta'] = delta
            if not reset:
                for replica, values in waits.items():
                    old = prior_waits[replica].get('samples_total')
                    current = values['samples_total']
                    if not isinstance(old, (int, float)) or current < old:
                        reset = True
                        break
                    delta = int(current - old)
                    wait_delta += delta
                    window['per_replica'].setdefault(replica, {})['raw_queue_wait_samples_delta'] = delta
            if reset:
                window.update(reason='counter_reset_or_invalid', per_replica={})
            else:
                detected = resync_delta > 0
                window.update(status='DETECTED' if detected else 'CLEAR',
                              reason='new_consumer_resync' if detected else 'window_clear',
                              consumer_resync_total_delta=resync_delta,
                              raw_queue_wait_samples_delta=wait_delta)
    return dict(measurement_scope='diagnostic_only_not_market_acceptance',
                identity=identity, consumer_queue=queue_summary,
                raw_queue_wait=wait_summary, window=window)


def restart_window(current: dict, previous: dict | None) -> dict:
    """Keep history visible while separating new auto and manual restarts."""
    changes = []
    for name, item in current.items():
        old = (previous or {}).get(name)
        if old and any(item.get(key) != old.get(key) for key in ('MainPID', 'NRestarts')):
            changes.append(name)
    return dict(baseline_available=previous is not None, changed_units=changes,
                historical_restarts={name: int(item.get('NRestarts', 0)) for name, item in current.items()})


def _last_json_line(path: Path) -> dict[str, object]:
    with path.open("rb") as handle:
        size = path.stat().st_size
        handle.seek(max(0, size - 1_048_576))
        lines = handle.read().splitlines()
    if not lines:
        raise RuntimeError(f"empty JSONL file: {path}")
    return json.loads(lines[-1])


def _compacted_sequence_summary(entry: dict[str, object]) -> tuple[int, int]:
    payload = base64.b64decode(
        str(entry["journal_sequence_deltas_base64"]), validate=True
    )
    count = 0
    previous = current = shift = 0
    for byte in payload:
        current |= (byte & 0x7F) << shift
        if byte & 0x80:
            shift += 7
            continue
        previous += current
        count += 1
        current = shift = 0
    if shift or count != int(entry["record_count"]):
        raise RuntimeError("compacted reclamation sequence evidence is invalid")
    return count, previous


def _wal_snapshot(wal_root: Path, archive_root: Path, offset_root: Path, *, previous=None) -> dict:
    import fcntl
    from realtime.maintenance.wal_reclamation_progress import progress
    watermark = json.loads((archive_root/'archive-watermark.json').read_text())['contiguous_journal_sequence']
    derived = json.loads((offset_root/'derived-offset.json').read_text())['journal_sequence']
    eligible={};unverified=0;sealed_count=0

    lock_path = wal_root / ".reclamation.lock"
    with lock_path.open("rb") as lock:
        fcntl.flock(lock, fcntl.LOCK_SH)
        ledger_path = wal_root / "reclaimed-segments.json"
        ledger = json.loads(ledger_path.read_text(encoding="utf-8"))
        reclaimed = [
            sequence
            for segment in ledger["segments"]
            for sequence in segment["journal_sequences"]
        ]
        compacted_segments = ledger.get("compacted_segments", [])
        compacted_summaries = [
            _compacted_sequence_summary(segment) for segment in compacted_segments
        ]
        compacted_count = sum(item[0] for item in compacted_summaries)
        compacted_high = max((item[1] for item in compacted_summaries), default=0)
        sealed: list[int] = []
        unsealed: list[int] = []
        live_segments = tuple(wal_root.rglob("*.wal.jsonl"))
        reclaimable_segments = 0
        for path in live_segments:
            target = (
                sealed
                if (path.parent.parent / ".identity-sealed.json").is_file()
                else unsealed
            )
            if target is sealed:
                sealed_count += 1
            with path.open("rb") as handle:
                first = json.loads(handle.readline())["journal_sequence"]
            last = _last_json_line(path)["journal_sequence"]
            target.extend((int(first), int(last)))
            if target is sealed and int(last)<=min(int(watermark),int(derived)):
                relative=path.relative_to(wal_root).as_posix()
                key=hashlib.sha256(relative.encode()).hexdigest()
                manifest_path=archive_root/'segments'/key/'manifest.json'
                try:
                    if manifest_path.is_symlink() or manifest_path.stat().st_size>4*1024**2:raise ValueError('manifest bounds')
                    manifest=json.loads(manifest_path.read_bytes())
                    checksum=manifest.pop('manifest_sha256')
                    canonical=json.dumps(manifest,sort_keys=True,separators=(',',':'),allow_nan=False).encode()
                    seq=manifest['journal_sequences']
                    if (hashlib.sha256(canonical).hexdigest()!=checksum or manifest['archive_id']!=key
                            or manifest['wal_relative_path']!=relative or not seq or seq[0]!=first or seq[-1]!=last
                            or len(seq)!=manifest['record_count']):raise ValueError('manifest binding')
                    identity=hashlib.sha256((key+checksum).encode()).hexdigest()
                    eligible[identity]=dict(bytes=path.stat().st_size,relative_path=relative,sequence_first=first,sequence_last=last)
                    reclaimable_segments+=1
                except (OSError,ValueError,KeyError,TypeError):unverified+=1
        fcntl.flock(lock, fcntl.LOCK_UN)
    watermark = json.loads(
        (archive_root / "archive-watermark.json").read_text(encoding="utf-8")
    )["contiguous_journal_sequence"]
    derived = json.loads(
        (offset_root / "derived-offset.json").read_text(encoding="utf-8")
    )["journal_sequence"]
    sequences = [compacted_high, *reclaimed, *sealed, *unsealed]
    sealed_sequences = [compacted_high, *reclaimed, *sealed]
    boot=Path('/proc/sys/kernel/random/boot_id').read_text().strip()
    window=progress(eligible,previous,mono_ns=time.monotonic_ns(),boot_id=boot)
    return {
        "archive_watermark": int(watermark),
        "derived_offset": int(derived),
        "journal_high": max(sequences, default=0),
        "sealed_high": max(sealed_sequences, default=0),
        "unsealed_low": min(unsealed, default=0),
        "live_segments": len(live_segments),
        "reclaimable_segments": reclaimable_segments,
        "sealed_segments":sealed_count,
        "reclamation_unverified_segments":unverified,
        "reclamation_window":window,
        "reclaimed_segments": len(ledger["segments"]) + len(compacted_segments),
        "reclaimed_records": len(reclaimed) + compacted_count,
        "compacted_reclaimed_segments": len(compacted_segments),
        "reclamation_age_seconds": window['oldest_wait_seconds'],
        "legacy_ledger_age_seconds":max(0,int(datetime.now(timezone.utc).timestamp()-ledger_path.stat().st_mtime)),
    }


def _secure_ingress_ready(listeners: set[int]) -> bool:
    nginx_path = Path("/etc/nginx/conf.d/data-platform-stable-26001.conf")
    paths = (
        nginx_path,
        Path("/etc/data-platform/realtime/tls/server-chain.pem"),
        Path("/etc/data-platform/realtime/tls/server-key.pem"),
    )
    if 26001 not in listeners or 443 in listeners or not all(path.is_file() for path in paths):
        return False
    nginx = nginx_path.read_text(encoding="utf-8")
    return (
        "listen 192.168.251.1:26001 ssl;" in nginx
        and "listen 127.0.0.1:26001;" in nginx
        and "ssl_verify_client" not in nginx
        and "limit_conn realtime_principal" not in nginx
        and "location = /auth/token/refresh" not in nginx
    )


def _plain_ingress_ready(listeners: set[int]) -> bool:
    nginx_path = Path("/etc/nginx/conf.d/data-platform-stable-26001.conf")
    marker = Path("/etc/data-platform/realtime/ingress-26001-plain-active")
    if 26001 not in listeners or 443 in listeners or not nginx_path.is_file() or not marker.is_file():
        return False
    nginx = nginx_path.read_text(encoding="utf-8")
    return (
        "listen 192.168.251.1:26001;" in nginx
        and "listen 127.0.0.1:26001;" in nginx
        and "listen 192.168.251.1:26001 ssl;" not in nginx
        and "ssl_certificate " not in nginx
        and "ssl_verify_client" not in nginx
        and "auth_request" not in nginx
    )


def evaluate(
    *,
    expected_commit: str,
    legacy_gateway_commit: str | None = None,
    source_commit: str | None = None,
    hot_role_releases: dict[str, str] | None = None,
    http_compat_releases: dict[str, str] | None = None,
    component_releases: dict[str, str] | None = None,
    units: dict[str, dict[str, str]],
    releases: dict[str, str | None],
    listeners: set[int],
    health: list[dict[str, object]],
    stable_health: dict[str, object],
    metrics: dict[str, list[float]],
    wal: dict[str, int],
    disk_free_bytes: int,
    disk_free_inodes: int,
    slice_memory_current_bytes: int,
    slice_memory_max_bytes: int,
    previous_observed: Mapping[str, int | float] | None = None,
) -> tuple[dict[str, bool], dict[str, int | float]]:
    legacy_expected = legacy_gateway_commit or expected_commit
    role_releases = validate_hot_role_releases(hot_role_releases) if hot_role_releases is not None else {}
    role_releases = {**role_releases, **(validate_http_compat_releases(http_compat_releases)
                                       if http_compat_releases is not None else {})}
    samples = metrics.get("data_platform_realtime_internal_fit_total_latency_samples_total", [])
    p99 = metrics.get("data_platform_realtime_internal_fit_total_latency_p99_ns", [])
    role_up = metrics.get("data_platform_realtime_role_up", [])
    observed = {
        **{k:v for k,v in wal.items() if type(v) in (int,float)},
        "disk_free_bytes": disk_free_bytes,
        "disk_free_inodes": disk_free_inodes,
        "slice_memory_current_bytes": slice_memory_current_bytes,
        "slice_memory_max_bytes": slice_memory_max_bytes,
        "active_subscriptions": sum(
            metrics.get("data_platform_realtime_active_subscription_count", [])
        ),
        "input_gap_total": sum(
            metrics.get("data_platform_realtime_input_gap_total", [])
        ),
        "output_would_block_total": sum(
            metrics.get("data_platform_realtime_output_would_block_total", [])
        ),
        "callback_overflow_total": sum(
            metrics.get("data_platform_realtime_callback_overflow_total", [])
        ),
        "internal_fit_p99_ns": max(p99, default=0),
        "internal_fit_samples": sum(samples),
        "internal_fit_measurement_available": int(sum(samples) > 0),
        "secure_ingress_ready": int(_secure_ingress_ready(listeners)),
        "plain_ingress_ready": int(_plain_ingress_ready(listeners)),
    }
    previous = previous_observed or {}
    datacenter = units.get("data-platform-realtime-qmt-datacenter.service", {})
    try:
        datacenter_memory_current = int(datacenter.get("MemoryCurrent", ""))
        datacenter_memory_max = int(datacenter.get("MemoryMax", ""))
    except ValueError:
        datacenter_memory_current = -1
        datacenter_memory_max = 0
    observed["qmt_datacenter_memory_current_bytes"] = datacenter_memory_current
    observed["qmt_datacenter_memory_max_bytes"] = datacenter_memory_max

    def counter_delta(name: str) -> int | float:
        current = observed[name]
        prior = previous.get(name)
        if not isinstance(prior, (int, float)) or isinstance(prior, bool):
            return current
        # Process restarts reset counters. Treat the new value as the delta so
        # a post-restart fault still fails instead of being hidden by rollover.
        return current - prior if current >= prior else current

    observed.update(
        {
            "input_gap_delta": counter_delta("input_gap_total"),
            "output_would_block_delta": counter_delta("output_would_block_total"),
            "callback_overflow_delta": counter_delta("callback_overflow_total"),
        }
    )
    cold_releases = {
        unit: value
        for unit, value in releases.items()
        if unit in COLD_CHAIN_RELEASE_UNITS
    }
    checks = {
        "all_units_active": all(
            item.get("ActiveState") == "active" and int(item.get("MainPID", "0")) > 0
            for item in units.values()
        ),
        "no_unit_restarts": all(
            int(item.get("NRestarts", "-1")) == 0 for item in units.values()
        ),
        "release_uniform": all(
            value == (legacy_expected if unit in LEGACY_GATEWAY_UNITS else
                      (source_commit or expected_commit) if unit == "data-platform-realtime-qmt-source.service" else role_releases.get(unit, expected_commit))
            for unit, value in releases.items()
            if unit not in COLD_CHAIN_RELEASE_UNITS
        ) and all(releases.get(unit) == value for unit, value in role_releases.items()),
        "cold_chain_release_identified": all(
            isinstance(value, str) and re.fullmatch(r"[0-9a-f]{40}", value)
            for value in cold_releases.values()
        )
        and all(
            unit in cold_releases
            for unit in COLD_CHAIN_RELEASE_UNITS
            if unit in units
        ),
        "required_ports_listening": set(REQUIRED_PORTS).issubset(listeners),
        "gateways_ready": len(health) == len(HEALTH_PORTS)
        and all(
            item.get("status") == "ready"
            and item.get("release_commit")
            == (legacy_expected if port in LEGACY_GATEWAY_PORTS else expected_commit)
            for port, item in zip(HEALTH_PORTS, health, strict=True)
        ),
        "stable_entry_ready": stable_health.get("ready") is True
        and stable_health.get("realtime_ready") is True,
        "telemetry_fresh": bool(role_up) and all(value == 1 for value in role_up),
        "source_subscribed": observed["active_subscriptions"] > 0,
        "qmt_datacenter_memory_bounded": datacenter_memory_max > 0
        and 0 <= datacenter_memory_current * 100 < datacenter_memory_max * 85,
        "no_input_gap": observed["input_gap_delta"] == 0,
        "no_live_publish_drop": observed["output_would_block_delta"] == 0,
        "no_callback_overflow": observed["callback_overflow_delta"] == 0,
        "worker_processing_p99_bounded": bool(samples) and sum(samples) > 0
        and len(samples) == len(p99) and all(math.isfinite(v) and v >= 0 for v in (*samples, *p99))
        and observed["internal_fit_p99_ns"] <= INTERNAL_P99_LIMIT_NS,
        "cold_archive_caught_up": wal["archive_watermark"] >= wal["sealed_high"],
        "derived_caught_up_to_sealed": wal["derived_offset"] >= wal["sealed_high"],
        "wal_sequence_boundary_safe": wal["unsealed_low"] == 0
        or wal["sealed_high"] + 1 == wal["unsealed_low"],
        "wal_reclamation_progressing": wal.get('reclamation_unverified_segments',0)==0
        and (wal["reclaimable_segments"] == 0 or wal["reclamation_age_seconds"] <= 900),
        "wal_disk_free": disk_free_bytes >= 20 * 1024**3 and disk_free_inodes >= 100_000,
        "slice_memory_bounded": slice_memory_current_bytes * 100
        < slice_memory_max_bytes * 80,
    }
    if component_releases is not None:
        # Main validates the complete approved profile before this call.
        checks['release_uniform'] = component_release_check(component_releases, releases)['status'] == 'PASS'
        checks['gateways_ready'] = len(health) == len(HEALTH_UNITS) and all(
            item.get('status') == 'ready' and item.get('release_commit') == component_releases.get(unit)
            for unit, item in zip(HEALTH_UNITS, health, strict=True)
        )
    return checks, observed


def _previous_hash(evidence_root: Path) -> str | None:
    for path in sorted(evidence_root.glob("*.jsonl"), reverse=True):
        try:
            value = _last_json_line(path).get("sample_sha256")
        except (OSError, ValueError, json.JSONDecodeError, RuntimeError):
            continue
        if isinstance(value, str) and len(value) == 64:
            return value
    return None


def _previous_observed(evidence_root: Path) -> dict[str, int | float] | None:
    for path in sorted(evidence_root.glob("*.jsonl"), reverse=True):
        try:
            value = _last_json_line(path).get("observed")
        except (OSError, ValueError, json.JSONDecodeError, RuntimeError):
            continue
        if isinstance(value, dict) and all(
            isinstance(item, (int, float)) and not isinstance(item, bool)
            for item in value.values()
        ):
            return value
    return None


def _persist(evidence_root: Path, body: dict[str, object]) -> str:
    evidence_root.mkdir(parents=True, exist_ok=True, mode=0o750)
    previous = _previous_hash(evidence_root)
    chained = {**body, "previous_sample_sha256": previous}
    digest = _sha256(_canonical(chained))
    document = {**chained, "sample_sha256": digest}
    path = evidence_root / f"{body['observed_at_utc'][:10]}.jsonl"
    descriptor = os.open(path, os.O_WRONLY | os.O_APPEND | os.O_CREAT, 0o640)
    try:
        os.write(descriptor, _canonical(document) + b"\n")
        os.fsync(descriptor)
    finally:
        os.close(descriptor)
    return digest


def _write_prometheus(path: Path, checks: dict[str, bool], observed: dict[str, int | float], *, acceptance_ready: bool = False) -> None:
    import grp

    lines = [
        f'data_platform_realtime_monitor_check{{check="{name}"}} {int(value)}'
        for name, value in sorted(checks.items())
    ]
    lines.extend(
        f"data_platform_realtime_monitor_{name} {value}"
        for name, value in sorted(observed.items())
    )
    lines.append(
        f"data_platform_realtime_monitor_acceptance_ready {int(acceptance_ready)}"
    )
    payload = ("\n".join(lines) + "\n").encode()
    path.parent.mkdir(parents=True, exist_ok=True, mode=0o750)
    with tempfile.NamedTemporaryFile(dir=path.parent, delete=False) as handle:
        handle.write(payload)
        handle.flush()
        os.fsync(handle.fileno())
        temporary = Path(handle.name)
    os.chmod(temporary, 0o640)
    os.chown(temporary, 0, grp.getgrnam("dp-realtime").gr_gid)
    os.replace(temporary, path)


def approved_split_phase(source_ns,config_path=Path('/etc/data-platform/realtime/split-runtime.json')):
    """Classify source progress with the pinned calendar, never observation time."""
    if type(source_ns) is not int or source_ns<=0:return 'UNKNOWN'
    try:
        body=Path(config_path).read_bytes()
        if len(body)>65536:return 'UNKNOWN'
        value=json.loads(body)
        from realtime.streaming.trading_calendar import load_trading_calendar_manifest
        from realtime.split_runtime.monitor_contracts import market_phase
        calendar=load_trading_calendar_manifest(Path(value['calendar_path']),
            expected_market_key=value['market_key'],expected_manifest_sha256=value['calendar_sha256'])
        return market_phase(source_ns,calendar)
    except (OSError,ValueError,KeyError,TypeError,ImportError):return 'UNKNOWN'


def cold_query_checks(journal_high: int, *, phase='UNKNOWN') -> tuple[dict[str, bool], dict[str, float]]:
    """Probe only bounded snapshot/tail reads, never rebuild history in monitor."""
    checks = {"cold_query_ready": False, "cold_raw_tail_bounded": False,
              "cold_bar_history_bounded": False}
    observed: dict[str, float] = {}
    try:
        marker = json.loads(COLD_QUERY_RELEASE_MARKER.read_text())
        port, commit = marker["port"], marker["commit"]
        if (type(port) is not int or port not in (28769, 28770)
                or not isinstance(commit, str) or not re.fullmatch(r"[a-f0-9]{40}", commit)):
            return checks, observed
        with urllib.request.urlopen(f"http://127.0.0.1:{port}/health", timeout=2) as response:
            health = json.load(response)
        projection = health.get("bar_projection", {})
        checks["cold_query_ready"] = (health.get("status") == "ok"
            and health.get("release_commit") == commit and projection.get("ready") is True)
        if not checks["cold_query_ready"]:
            return checks, observed
        paths = {
            "cold_raw_tail_bounded": f"/api/v1/realtime/raw/replay?after_cursor={max(0, journal_high-3)}&limit=1",
            "cold_bar_history_bounded": "/api/v1/realtime/bars/history?symbols=601318.SH&periods=1m&limit=1",
        }
        for name, path in paths.items():
            started = time.monotonic()
            try:
                with urllib.request.urlopen("http://127.0.0.1:26001" + path, timeout=2) as response:
                    payload = json.load(response)
                    valid = isinstance(payload.get("events" if "raw" in name else "bars"), list)
                if name=='cold_bar_history_bounded' and phase=='POSTCLOSE':valid=False
                elapsed = time.monotonic() - started
                observed[name + "_seconds"] = elapsed
                checks[name] = valid and elapsed < 2
            except urllib.error.HTTPError as error:
                checks[name]=False
                if name=='cold_bar_history_bounded' and phase=='POSTCLOSE' and error.code==503:
                    try:
                        data=error.read(8193)
                        checks[name]=(len(data)<=8192 and json.loads(data).get('detail')=='current session recovery unavailable')
                    except (OSError,ValueError,TypeError,AttributeError):pass
            except (OSError, ValueError, TypeError):
                checks[name] = False
    except (OSError, ValueError, KeyError, TypeError, AttributeError):
        pass
    return checks, observed


def main() -> int:
    from realtime.deployment.cold_retirement import load_manifest
    if load_manifest() is not None:
        from scripts.verify.monitor_hot_only import main as hot_only_main
        return hot_only_main()
    parser = argparse.ArgumentParser()
    parser.add_argument("--expected-commit", required=True)
    parser.add_argument('--component-release-profile', type=Path, default=COMPONENT_RELEASE_MARKER)
    parser.add_argument(
        "--evidence-root",
        type=Path,
        default=Path("/var/lib/data-platform/realtime/monitor/evidence"),
    )
    parser.add_argument(
        "--prometheus-output",
        type=Path,
        default=Path("/var/lib/data-platform/realtime/monitor/current.prom"),
    )
    args = parser.parse_args()
    if not re.fullmatch(r"[0-9a-f]{40}", args.expected_commit):
        parser.error("expected commit must be a full Git SHA")
    legacy_gateway_commit = args.expected_commit
    if LEGACY_GATEWAY_RELEASE_MARKER.is_file():
        legacy_gateway_commit = LEGACY_GATEWAY_RELEASE_MARKER.read_text(
            encoding="ascii"
        ).strip()
        if not re.fullmatch(r"[0-9a-f]{40}", legacy_gateway_commit):
            raise RuntimeError("legacy gateway release marker is invalid")

    component_profile = None
    component_releases = None
    profile_error = None
    try:
        component_profile = json.loads(args.component_release_profile.read_text(encoding='utf-8'))
        component_releases = validate_component_releases(component_profile)
    except (OSError, ValueError) as error:
        profile_error = type(error).__name__ + ': ' + str(error)
    units = _unit_snapshot(MONITORED_UNITS)
    isolation = None
    if ORIGINAL_ISOLATION_MARKER.is_file():
        isolation = json.loads(ORIGINAL_ISOLATION_MARKER.read_text())
        if not re.fullmatch(r"[0-9a-f]{40}", isolation["commit"]):
            raise RuntimeError("original isolation release marker is invalid")
    releases = {
        unit: _process_release(int(item["MainPID"]))
        for unit, item in units.items()
        if int(item.get("MainPID", "0")) > 0
    }
    hot_role_releases = (validate_hot_role_releases(json.loads(HOT_ROLE_RELEASE_MARKER.read_text()))
                         if HOT_ROLE_RELEASE_MARKER.is_file() else None)
    http_compat_releases = (validate_http_compat_releases(json.loads(HTTP_COMPAT_RELEASE_MARKER.read_text()))
                           if HTTP_COMPAT_RELEASE_MARKER.is_file() else None)
    listeners = _listeners()
    health = [
        json.loads(_http(f"http://127.0.0.1:{port}/healthz"))
        for port in HEALTH_PORTS
    ]
    stable_health = json.loads(_http("http://127.0.0.1:26001/health"))
    metric_payload = _http("http://127.0.0.1:9108/metrics").decode()
    metric_observed_at = datetime.now(timezone.utc).isoformat().replace('+00:00', 'Z')
    metrics = _metrics(metric_payload)
    previous_body = None
    for path in sorted(args.evidence_root.glob('*.jsonl'), reverse=True):
        try:
            previous_body = _last_json_line(path)
            break
        except (OSError, ValueError, RuntimeError):
            continue
    wal_root = Path("/var/lib/data-platform/realtime/raw-wal")
    wal = _wal_snapshot(
        wal_root,
        Path("/cold/thinktrader/realtime-v2"),
        Path("/var/lib/data-platform/realtime/checkpoint-offset"),
        previous=(previous_body or {}).get('wal_reclamation_window'),
    )
    stat = os.statvfs(wal_root)
    slice_memory_current, slice_memory_max = _slice_memory()
    checks, observed = evaluate(
        expected_commit=args.expected_commit,
        legacy_gateway_commit=legacy_gateway_commit,
        source_commit=isolation["commit"] if isolation else None,
        hot_role_releases=hot_role_releases,
        http_compat_releases=http_compat_releases,
        component_releases=component_releases,
        units=units,
        releases=releases,
        listeners=listeners,
        health=health,
        stable_health=stable_health,
        metrics=metrics,
        wal=wal,
        disk_free_bytes=stat.f_bavail * stat.f_frsize,
        disk_free_inodes=stat.f_favail,
        slice_memory_current_bytes=slice_memory_current,
        slice_memory_max_bytes=slice_memory_max,
        previous_observed=_previous_observed(args.evidence_root),
    )
    checks['component_release_profile_valid'] = component_releases is not None
    if component_releases is None:
        checks['release_uniform'] = False
    release_verification = (component_release_check(component_releases, releases)
                            if component_releases is not None else
                            dict(status='UNVERIFIED', reason='missing_or_invalid_profile', error=profile_error))
    if LEGACY_GATEWAY_RELEASE_MARKER.is_file():
        original_ws_ready = _original_poller_ws_ready()
        observed["original_poller_ws_ready"] = int(original_ws_ready)
        checks["original_poller_ws_ready"] = original_ws_ready
    split_phase='UNKNOWN'
    if SPLIT_RELEASE_MARKER.is_file():
        from realtime.split_runtime.monitor_contracts import sample_source_time_ns
        from scripts.verify.acceptance_snapshot import bounded_bytes
        try:
            source_status=json.loads(bounded_bytes(Path('/var/lib/data-platform/realtime-split/status-l2.json')))
            split_phase=approved_split_phase(sample_source_time_ns(source_status))
        except (OSError,ValueError,TypeError):pass
    cold_checks, cold_observed = cold_query_checks(wal["journal_high"],phase=split_phase)
    checks.update(cold_checks)
    observed.update(cold_observed)
    original_units = {}
    if isolation:
        gateway_commit = isolation.get("gateway_commit", isolation["commit"])
        if not re.fullmatch(r"[0-9a-f]{40}", gateway_commit):
            raise ValueError("invalid original gateway release")
        release = Path("/opt/data-platform/releases") / gateway_commit
        # A deployed symlink resolves inside the monitor's immutable release.
        # Only the read-only probe changes; original gateway code stays pinned.
        monitor_release = Path(__file__).resolve().parents[2]
        modern_probe = (monitor_release / 'scripts/verify/probe_isolated_original_ws.py').is_file()
        probe_release = monitor_release if modern_probe else release
        probe = subprocess.run(
            ["/opt/data-platform/venv-realtime-core/bin/python", "-m", "scripts.verify.probe_isolated_original_ws"]
            + (['--allow-historical-restarts'] if modern_probe else []),
            cwd=probe_release, env={**os.environ, "PYTHONPATH": str(probe_release)},
            timeout=40, capture_output=True, check=False,
        )
        checks["original_route_process_isolation_ready"] = probe.returncode == 0
        if probe.returncode == 0 and modern_probe:
            original_units = json.loads(probe.stdout).get('units', {})
            original_restarts = restart_window(original_units, (previous_body or {}).get('original_units'))
            checks['no_new_original_gateway_restarts'] = not original_restarts['changed_units']
    stream_marker = Path("/etc/data-platform/realtime/stream-ws-isolation.json")
    stream_units = {}
    checks['new_stream_process_isolation_ready'] = False
    if stream_marker.is_file():
        stream_isolation = json.loads(stream_marker.read_text())
        stream_commit = stream_isolation.get("commit", "")
        if not re.fullmatch(r"[0-9a-f]{40}", stream_commit):
            raise ValueError("invalid stream isolation release")
        # The monitor's reviewed probe understands per-component releases;
        # running the old marker's probe forces all six units to one obsolete SHA.
        monitor_release = Path(__file__).resolve().parents[2]
        if component_releases is not None and (monitor_release / 'scripts/verify/probe_isolated_stream_ws.py').is_file():
            probe = subprocess.run(
                ["/opt/data-platform/venv-realtime-core/bin/python", "-m", "scripts.verify.probe_isolated_stream_ws",
                 '--component-release-profile', str(args.component_release_profile)],
                cwd=monitor_release, env={**os.environ, "PYTHONPATH": str(monitor_release)},
                timeout=45, capture_output=True, check=False,
            )
            checks["new_stream_process_isolation_ready"] = probe.returncode == 0
            if probe.returncode == 0:
                stream_units = json.loads(probe.stdout).get('units', {})
    identity = {name: {key: item.get(key) for key in ('MainPID', 'ExecMainStartTimestampMonotonic', 'NRestarts')}
                for name, item in units.items()
                if 'l2-worker' in name or 'qmt-source' in name}
    identity['host_boot_id'] = Path('/proc/sys/kernel/random/boot_id').read_text().strip()
    input_gap_attribution=component_input_gap(metric_payload,
        (previous_body or {}).get('input_gap_attribution'),units=units,releases=releases,
        boot_id=identity['host_boot_id'])
    input_gap_attribution.update(window_started_at_utc=(previous_body or {}).get('metric_observed_at_utc'),
                                 window_ended_at_utc=metric_observed_at)
    # Preserve the legacy aggregate and its check. An independent per-component
    # guard prevents a resetting consumer from cancelling another's new gap.
    checks['input_gap_attribution_complete']=input_gap_attribution['status']=='AVAILABLE'
    checks['no_component_input_gap']=not input_gap_attribution['new_gap_detected']
    latency = callback_fit_window(metric_payload, (previous_body or {}).get('callback_fit_window'), identity=identity, minimum_replicas=2)
    worker_latency = worker_processing_window(metric_payload, (previous_body or {}).get('worker_processing_window'), identity=identity, minimum_replicas=2)
    diagnostic_identity = {
        name: {key: item.get(key) for key in ('MainPID', 'ExecMainStartTimestampMonotonic', 'NRestarts')}
        for name, item in {**{name: item for name, item in units.items() if 'l2-worker' in name},
                           **stream_units}.items()
    }
    if len(diagnostic_identity) == 8:
        diagnostic_identity['host_boot_id'] = identity['host_boot_id']
    else:
        diagnostic_identity = {}
    queue_diagnostics = derived_queue_diagnostics(
        metric_payload, (previous_body or {}).get('derived_queue_diagnostics'),
        identity=diagnostic_identity,
    )
    for measurement in (latency, worker_latency):
        measurement['window_started_at_utc'] = (previous_body or {}).get('metric_observed_at_utc')
        measurement['window_ended_at_utc'] = metric_observed_at
    restart = restart_window(units, (previous_body or {}).get('units'))
    if restart['baseline_available']:
        checks['no_unit_restarts'] = not restart['changed_units']
    # UNVERIFIED is not a live outage at night, but never earns acceptance PASS.
    checks['callback_fit_no_measured_violation'] = latency['status'] != 'FAIL'
    checks['worker_processing_p99_bounded'] = worker_latency['status'] == 'PASS'
    worker_strict = worker_processing_strict_window(
        metric_payload, (previous_body or {}).get('worker_processing_strict_window'), identity=identity)
    worker_strict['window_started_at_utc'] = (previous_body or {}).get('metric_observed_at_utc')
    worker_strict['window_ended_at_utc'] = metric_observed_at
    checks['worker_processing_every_message_lt_1ms'] = worker_strict['status'] == 'PASS'
    observed['callback_fit_window_available'] = int(latency['status'] != 'UNVERIFIED')
    observed['callback_fit_window_passed'] = int(latency['status'] == 'PASS')
    observed['derived_queue_metrics_available'] = int(
        queue_diagnostics['consumer_queue']['availability'] == 'AVAILABLE')
    observed['derived_queue_pressure_detected'] = int(
        queue_diagnostics['consumer_queue']['pressure_status'] == 'DETECTED')
    observed['raw_queue_wait_metrics_available'] = int(
        queue_diagnostics['raw_queue_wait']['availability'] == 'AVAILABLE')
    observed['raw_queue_wait_samples_total'] = queue_diagnostics['raw_queue_wait']['samples_total']
    observed['derived_queue_resync_window_detected'] = int(
        queue_diagnostics['window']['status'] == 'DETECTED')
    observed['raw_queue_wait_new_samples_total'] = (
        queue_diagnostics['window']['raw_queue_wait_samples_delta'] or 0)
    acceptance_ready = all(checks.values()) and latency['status'] == worker_latency['status'] == 'PASS'
    observed_at = datetime.now(timezone.utc).isoformat().replace("+00:00", "Z")
    body: dict[str, object] = {
        'wal_reclamation_window':wal['reclamation_window'],
        'wal_snapshot':wal,
        "input_gap_attribution": input_gap_attribution,
        "worker_processing_strict_window": worker_strict,
        "version": "data_platform_realtime_long_run.v1",
        "observed_at_utc": observed_at,
        "metric_observed_at_utc": metric_observed_at,
        "expected_commit": args.expected_commit,
        "legacy_gateway_commit": legacy_gateway_commit,
        "hot_role_releases": hot_role_releases,
        "http_compat_releases": http_compat_releases,
        "component_release_profile": component_profile,
        "component_release_verification": release_verification,
        "passed": all(checks.values()),
        "checks": checks,
        "observed": observed,
        "units": units,
        "releases": releases,
        "listeners": sorted(listeners),
        "gateway_health": health,
        "stable_health": stable_health,
        "callback_fit_window": latency,
        "worker_processing_window": worker_latency,
        "derived_queue_diagnostics": queue_diagnostics,
        "latency_contract": LATENCY_CONTRACT,
        "restart_window": restart,
        "original_units": original_units,
        "stream_units": stream_units,
        "acceptance_ready": acceptance_ready,
    }
    if SPLIT_RELEASE_MARKER.is_file():
        try:
            from realtime.split_runtime.monitor import deployed_evidence
            marker=json.loads(SPLIT_RELEASE_MARKER.read_bytes())
            split=deployed_evidence('/var/lib/data-platform/realtime-split',marker['components'],
                                    (previous_body or {}).get('split_runtime'),phase=split_phase)
            body['split_runtime']=split
            checks['split_processes_and_evidence']=all(split['checks'].values())
            checks['split_no_unit_restarts']=split['baseline_available'] and not split['changed_units']
            checks['split_every_event_lt_1ms']=split['latency_every_event_lt_1ms']=='PASS'
            body['legacy_latency_evidence']=dict(callback=latency,worker=worker_latency,strict=worker_strict)
            body['latency_measurement_scope']='CURRENT_SPLIT_SINGLE_BOOK_OWNER'
            current=split['current_latency']
            checks['worker_processing_every_message_lt_1ms']=current['worker']['status']=='PASS'
            checks['worker_processing_p99_bounded']=current['p99']['status']=='PASS'
            checks['split_ws_send_every_event_lt_1ms']=current['ws_send']['status']=='PASS'
            checks['callback_fit_no_measured_violation']=current['callback']['status']!='FAIL'
            body['current_latency']=current
            checks['no_unit_restarts']=checks['no_unit_restarts'] and checks['split_no_unit_restarts']
        except Exception as error:
            body['split_runtime_error']=type(error).__name__
            checks['split_processes_and_evidence']=False
        acceptance_ready=(all(checks.values()) and split_phase=='MARKET'
                          and all(value['status']=='PASS' for value in body.get('current_latency',{}).values())
                          and bool(body.get('current_latency')))
        body['passed']=all(checks.values());body['acceptance_ready']=acceptance_ready
    from realtime.public_gateway_monitor import MARKER as public_marker
    if public_marker.is_file():
        try:
            from realtime.public_gateway_monitor import collect as public_evidence
            public=public_evidence(json.loads(public_marker.read_bytes()),phase=split_phase)
            body['public_gateways']=public
            checks['four_public_gateway_processes_and_limits']=all(public['checks'].values())
            if 'current_latency' in body:
                from realtime.split_runtime.monitor_contracts import current_gateway_latency
                public_send=current_gateway_latency(public['health'].get('l2_features',{}),
                    (previous_body or {}).get('public_gateways',{}).get('health',{}).get('l2_features'),phase=split_phase)
                body['current_latency']['ws_send']=public_send
                body['public_ws_send_owner']='data-platform-public-l2-features.service'
                checks['split_ws_send_every_event_lt_1ms']=public_send['status']=='PASS'
        except Exception as error:
            body['public_gateway_error']=type(error).__name__
            checks['four_public_gateway_processes_and_limits']=False
        acceptance_ready=(all(checks.values()) and split_phase=='MARKET'
            and bool(body.get('current_latency')) and all(v['status']=='PASS' for v in body['current_latency'].values()))
        body['passed']=all(checks.values());body['acceptance_ready']=acceptance_ready
    digest = _persist(args.evidence_root, body)
    _write_prometheus(args.prometheus_output, checks, observed, acceptance_ready=acceptance_ready)
    failed = [name for name, passed in checks.items() if not passed]
    print(
        json.dumps(
            {"passed": not failed, "failed_checks": failed, "sample_sha256": digest},
            sort_keys=True,
        )
    )
    return int(bool(failed))


if __name__ == "__main__":
    sys.exit(main())
