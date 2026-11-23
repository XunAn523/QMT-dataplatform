"""Monitor the current live interfaces after explicit cold-feature retirement.

There are no archive, legacy-replica, WAL-history or cold-recovery reads here.
Retired checks are removed with an audit list, never changed to passing values.
"""
import argparse
from datetime import datetime, timezone
import json
import math
from pathlib import Path
import re
import shutil
import time
import urllib.request

from realtime.deployment.cold_retirement import ACTIVE_UNITS, RETIRED_UNITS, load_manifest, retired_state

RELEASES = Path('/etc/data-platform/realtime/hot-only-releases.json')
REMOVED_CHECKS = ('cold_archive_caught_up', 'cold_chain_release_identified',
    'cold_query_ready', 'cold_raw_tail_bounded', 'cold_bar_history_bounded',
    'derived_caught_up_to_sealed', 'wal_sequence_boundary_safe', 'wal_reclamation_progressing',
    'no_input_gap', 'no_component_input_gap', 'input_gap_attribution_complete')


def evaluate(states, expected, previous=None, *, retired=None):
    from realtime.deployment.cold_retirement import actual_release
    if set(expected) != ACTIVE_UNITS or any(not re.fullmatch('[0-9a-f]{40}', x) for x in expected.values()):
        raise ValueError('exact active release map required')
    keys = ('MainPID', 'NRestarts', 'ExecMainStartTimestampMonotonic', 'unit_sha256')
    changed = [u for u, state in states.items() if previous and any(
        state.get(k) != previous.get('units', {}).get(u, {}).get(k) for k in keys)]
    checks = dict(all_units_active=set(states) == ACTIVE_UNITS and all(
        s.get('ActiveState') == 'active' and int(s.get('MainPID', 0)) > 0 for s in states.values()),
        release_uniform=set(states) == ACTIVE_UNITS and all(
            actual_release(s) == expected[u] for u, s in states.items()),
        no_unit_restarts=bool(previous) and not changed)
    if retired is not None:
        checks['retired_services_stopped'] = set(retired) == RETIRED_UNITS and all(
            s.get('ActiveState') not in ('active', 'activating') and int(s.get('MainPID', 0)) == 0
            for s in retired.values())
    return dict(units=states, checks=checks, changed_units=changed,
        removed_checks=list(REMOVED_CHECKS), market_correctness='UNVERIFIED')


def _source_metrics(payload, subscriptions):
    values = {}
    for line in payload.splitlines():
        if 'role="qmt-source"' not in line:
            continue
        match = re.fullmatch(r'data_platform_realtime_(\w+)\{[^\n]*\}\s+([0-9.eE+-]+)', line)
        if match and match[1] in ('active_subscription_count', 'sdk_subscription_handle_count',
                'callback_overflow_total', 'callback_consecutive_overflow', 'role_up', 'would_block_total'):
            number = float(match[2])
            if not math.isfinite(number) or number < 0:
                raise ValueError('invalid source metric')
            values[match[1]] = number
    return values, dict(source_subscribed=values.get('active_subscription_count') ==
        len(subscriptions['l1']) + 3 * len(subscriptions['l2'])
        and values.get('sdk_subscription_handle_count') == 1 + 3 * len(subscriptions['l2'])
        and values.get('role_up') == 1,
        no_callback_overflow=values.get('callback_consecutive_overflow') == 0)


def main(argv=None):
    from scripts.verify.acceptance_snapshot import process_state, latest_json, bounded_bytes
    from scripts.verify.monitor_realtime_production import (
        _persist, _write_prometheus, _slice_memory, approved_split_phase)
    from realtime.public_gateway_monitor import collect as public_evidence
    from realtime.split_runtime.monitor import deployed_evidence
    from realtime.split_runtime.monitor_contracts import current_gateway_latency
    parser = argparse.ArgumentParser()
    parser.add_argument('--expected-commit', required=True)
    parser.add_argument('--component-release-profile', type=Path)
    parser.add_argument('--evidence-root', type=Path,
        default=Path('/var/lib/data-platform/realtime/monitor/evidence'))
    parser.add_argument('--prometheus-output', type=Path,
        default=Path('/var/lib/data-platform/realtime/monitor/current.prom'))
    args = parser.parse_args(argv)
    load_manifest() or parser.error('authorized hot-only manifest required')
    profile = json.loads(bounded_bytes(RELEASES, 65536))
    expected = profile['components']
    states = {u: process_state(u) for u in sorted(ACTIVE_UNITS)}
    retired = {u: retired_state(u) for u in sorted(RETIRED_UNITS)}
    now = datetime.now(timezone.utc)
    try:
        previous = latest_json(args.evidence_root / (now.astimezone().date().isoformat() + '.jsonl'))
        if previous.get('deployment_mode') != 'HOT_ONLY':
            previous = None
    except (OSError, ValueError):
        previous = None
    body = evaluate(states, expected, previous, retired=retired)
    checks = body['checks']
    config = json.loads(bounded_bytes('/etc/data-platform/realtime/split-runtime.json', 65536))
    subscriptions = {'l1': sorted(config['l1_symbols']), 'l2': sorted(config['l2_symbols'])}
    with urllib.request.urlopen('http://127.0.0.1:9108/metrics', timeout=3) as response:
        metrics = response.read(1024 * 1024 + 1)
    if len(metrics) > 1024 * 1024:
        raise ValueError('source metrics budget')
    source, source_checks = _source_metrics(metrics.decode(), subscriptions)
    checks.update(source_checks)
    before_source = (previous or {}).get('source_metrics', {})
    same_source = (previous or {}).get('units', {}).get('data-platform-realtime-qmt-source.service') == states['data-platform-realtime-qmt-source.service']
    drops = source.get('would_block_total')
    checks['no_live_publish_drop'] = drops is not None and (drops == 0 or (
        same_source and drops == before_source.get('would_block_total')))
    overflow = source.get('callback_overflow_total')
    checks['no_callback_overflow'] = checks['no_callback_overflow'] and overflow is not None and (
        overflow == 0 or (same_source and overflow == before_source.get('callback_overflow_total')))
    from realtime.split_runtime.monitor_contracts import sample_source_time_ns
    try:
        source_status=json.loads(bounded_bytes('/var/lib/data-platform/realtime-split/status-l2.json'))
        phase=approved_split_phase(sample_source_time_ns(source_status))
    except (OSError,ValueError,TypeError):phase='UNKNOWN'
    approved = {u: expected[u] for u in expected if u.startswith('data-platform-realtime-split@')}
    split = deployed_evidence('/var/lib/data-platform/realtime-split', approved,
        (previous or {}).get('split_runtime'), phase=phase)
    public = public_evidence(json.loads(bounded_bytes('/etc/data-platform/realtime/public-gateway-releases.json')), phase=phase)
    latency = split['current_latency']
    latency['ws_send'] = current_gateway_latency(public['health'].get('l2_features', {}),
        (previous or {}).get('public_gateways', {}).get('health', {}).get('l2_features'), phase=phase)
    checks['four_public_gateway_processes_and_limits'] = all(public['checks'].values())
    checks['split_processes_and_evidence'] = all(split['checks'].values())
    checks['split_no_unit_restarts'] = split['baseline_available'] and not split['changed_units']
    checks['callback_fit_no_measured_violation'] = latency['callback']['status'] != 'FAIL'
    checks['split_every_event_lt_1ms'] = latency['callback']['status'] == 'PASS'
    checks['worker_processing_every_message_lt_1ms'] = latency['worker']['status'] == 'PASS'
    checks['worker_processing_p99_bounded'] = latency['p99']['status'] == 'PASS'
    checks['split_ws_send_every_event_lt_1ms'] = latency['ws_send']['status'] == 'PASS'
    memory, limit = _slice_memory()
    checks['slice_memory_bounded'] = limit > 0 and memory < limit * .9
    dc = states['data-platform-realtime-qmt-datacenter.service']
    from realtime.maintenance.daily_qmt_backend import datacenter_memory
    dc_memory = datacenter_memory()
    checks['qmt_datacenter_memory_bounded'] = dc_memory['max'] > 0 and dc_memory['current'] < dc_memory['max'] * .8
    checks['realtime_disk_free'] = shutil.disk_usage('/var/lib/data-platform/realtime-split').free >= 5 * 1024**3
    pressure = json.loads(bounded_bytes('/etc/data-platform/realtime/pressure-policy.json', 65536))
    checks['pressure_policy_preserved'] = pressure.get('mode') == 'disabled-production'
    ready = all(checks.values()) and phase == 'MARKET'
    body.update(version='data_platform_realtime_long_run.v1', deployment_mode='HOT_ONLY',
        cold_persistence='REMOVED_BY_USER', observed_at_utc=now.isoformat().replace('+00:00', 'Z'),
        metric_observed_at_utc=now.isoformat().replace('+00:00', 'Z'),
        component_release_profile=profile, releases=expected, source_metrics=source,
        subscriptions=subscriptions, split_runtime=split, public_gateways=public,
        current_latency=latency, passed=all(checks.values()), acceptance_ready=ready,
        g00_unlocked=False, memory=dict(slice_current=memory, slice_max=limit, datacenter=dc_memory))
    digest = _persist(args.evidence_root, body)
    _write_prometheus(args.prometheus_output, checks, {}, acceptance_ready=ready)
    print(json.dumps(dict(passed=body['passed'], failed_checks=[k for k, v in checks.items() if not v], sample_sha256=digest)))
    return int(not body['passed'])


if __name__ == '__main__':
    raise SystemExit(main())
