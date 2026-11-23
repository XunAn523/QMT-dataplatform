"""Pure planning for the approved 2026-10-15 post-close cold-path release.

No subprocess, filesystem writes, environment reads or production operations.
The executor must recheck this plan immediately before each mutation.
"""
from datetime import datetime, time, timedelta, timezone
import re
import shlex

from scripts.verify.monitor_realtime_production import validate_component_releases

COLD_UNIT = 'data-platform-realtime-cold-query.service'
WRITER_UNIT = 'data-platform-realtime-legacy-parquet-writer.service'
CANDIDATE_UNITS = (COLD_UNIT, WRITER_UNIT)
PROFILE_PATH = '/etc/data-platform/realtime/component-release-profile.json'
MONITOR_PATH = '/usr/local/libexec/data-platform-realtime-production-monitor.py'
COLD_MARKER = '/etc/data-platform/realtime/cold-query-release.json'
WRITER_MARKER = '/etc/data-platform/realtime/legacy-parquet-release.json'
PYTHON = '/opt/data-platform/venv-realtime-core/bin/python'
DEPENDENCY_FIELDS = ('BindsTo', 'PartOf', 'Requires', 'BoundBy', 'ConsistsOf',
                     'RequiredBy', 'PropagatesStopTo', 'StopPropagatedFrom')
_SAFE_REQUIRES = frozenset({'sysinit.target', 'basic.target', 'system.slice',
                           '-.mount', 'data-platform-realtime-cold.slice'})
_SHANGHAI = timezone(timedelta(hours=8))


def _sha(value):
    if not isinstance(value, str) or not re.fullmatch('[0-9a-f]{40}', value):
        raise ValueError('full fixed Git SHA required')
    return value


def validate_window(now: datetime) -> None:
    """Never interpret a naive time or a later date as the approved window."""
    if not isinstance(now, datetime) or now.tzinfo is None or now.utcoffset() is None:
        raise ValueError('deployment window requires timezone-aware server time')
    local = now.astimezone(_SHANGHAI)
    if local.date().isoformat() != '2026-10-15' or local.time() < time(15, 30):
        raise ValueError('outside approved 2026-10-15 >=15:30 deployment window')


def _component_candidates(commit: str, values: dict | None) -> dict[str, str]:
    _sha(commit)
    if values is None:
        return {unit: commit for unit in CANDIDATE_UNITS}
    if not isinstance(values, dict) or set(values) != set(CANDIDATE_UNITS):
        raise ValueError('component candidates must identify exactly both allowed units')
    return {unit: _sha(value) for unit, value in values.items()}


def candidate_profile(previous: dict, commit: str, *, component_candidates: dict | None = None) -> dict:
    commit = _sha(commit)
    candidates = _component_candidates(commit, component_candidates)
    old = validate_component_releases(previous)
    result = {**old, **candidates}
    protected = set(old) - set(CANDIDATE_UNITS)
    if len(protected) != 35 or any(result[unit] != old[unit] for unit in protected):
        raise ValueError('35 unchanged component releases must be preserved')
    value = dict(version='realtime-component-releases.v1',
                 profile_id=f'postclose-20261015-{commit}', components=result)
    validate_component_releases(value)
    return value


def _command(unit: str, value: str, previous_commit: str, candidate_commit: str) -> str:
    if unit not in CANDIDATE_UNITS:
        raise ValueError('unit outside exact two-component deployment allowlist')
    _sha(previous_commit)
    _sha(candidate_commit)
    if (not isinstance(value, str) or not value or any(c in value for c in '\r\n\0$%\\')):
        raise ValueError('unsupported or expanding effective ExecStart')
    if value.startswith('ExecStart='):
        value = value.removeprefix('ExecStart=')
    try:
        args = shlex.split(value, posix=True)
    except ValueError:
        raise ValueError('invalid effective ExecStart quoting') from None
    environment = []
    if args and args[0] == '/usr/bin/env':
        args = args[1:]
        while args and re.fullmatch('[A-Za-z_][A-Za-z0-9_]*=.*', args[0]):
            environment.append(args.pop(0))
    if not args or args[0] != PYTHON:
        raise ValueError('unapproved ExecStart interpreter or env options')
    allowed = ([PYTHON, '-m', 'realtime.legacy_compat.parquet_checkpoint_service']
               if unit == WRITER_UNIT else
               [PYTHON, '-m', 'uvicorn', 'realtime.cold_api.app:create_env_app', '--factory',
                '--host', '127.0.0.1', '--port', '28769', '--workers', '1', '--no-access-log'])
    if args != allowed:
        raise ValueError('effective ExecStart differs from approved entrypoint and arguments')
    seen = set()
    replaced = []
    updates = {'PYTHONPATH': f'/opt/data-platform/releases/{candidate_commit}',
               'DATA_PLATFORM_REALTIME_RELEASE_COMMIT': candidate_commit}
    old_values = {'PYTHONPATH': f'/opt/data-platform/releases/{previous_commit}',
                  'DATA_PLATFORM_REALTIME_RELEASE_COMMIT': previous_commit}
    for item in environment:
        key, value = item.split('=', 1)
        if key in seen:
            raise ValueError('duplicate ExecStart environment variable')
        seen.add(key)
        if key in updates:
            if value != old_values[key]:
                raise ValueError('existing ExecStart release differs from approved profile')
            replaced.append(key + '=' + updates[key])
        else:
            replaced.append(item)
    replaced.extend(key + '=' + value for key, value in updates.items() if key not in seen)
    return shlex.join(['/usr/bin/env', *replaced, *args])


def render_dropin(unit: str, effective_execstart: str, previous_commit: str, candidate_commit: str) -> str:
    command = _command(unit, effective_execstart, previous_commit, candidate_commit)
    # An ExecStart reset affects only this service. No [Unit] dependency reset,
    # target operation, restart policy, ingress or shared EnvironmentFile change.
    return '[Service]\nExecStart=\nExecStart=' + command + '\n'


def dependency_blockers(states: dict) -> list[str]:
    """Report exact dependency direction before an executor may stop a unit.

    Outgoing PartOf only makes the candidate follow a parent target. It does not
    propagate stopping this child upward. Reverse ConsistsOf/BoundBy/RequiredBy
    and explicit PropagatesStopTo can stop other services and always block.
    Outgoing BindsTo or non-infrastructure Requires are conservatively blocked;
    this planner does not modify dependencies to make an unsafe graph pass.
    """
    blockers = []
    if not isinstance(states, dict) or set(states) != set(CANDIDATE_UNITS):
        return ['dependency evidence must identify exactly both candidate units']
    for unit in CANDIDATE_UNITS:
        state = states[unit]
        if not isinstance(state, dict) or any(name not in state for name in DEPENDENCY_FIELDS):
            blockers.append(f'{unit}: incomplete dependency evidence')
            continue
        for name in DEPENDENCY_FIELDS:
            value = state[name]
            if not isinstance(value, str) or '\n' in value:
                blockers.append(f'{unit}: invalid {name} evidence')
                continue
            links = set(value.split())
            if name in {'BoundBy', 'ConsistsOf', 'RequiredBy', 'PropagatesStopTo', 'BindsTo'}:
                unsafe = links
            elif name == 'Requires':
                unsafe = links - _SAFE_REQUIRES
            elif name == 'PartOf':
                # Expected legacy grouping is safe in this direction only.
                unsafe = links - {'data-platform-realtime.target'}
            else:  # StopPropagatedFrom is incoming; retain it for review.
                unsafe = links - {'data-platform-realtime.target'}
            if unsafe:
                blockers.append(f'{unit}: {name} stop/start propagation risk: {", ".join(sorted(unsafe))}')
    return blockers


def build_plan(*, candidate_commit: str, previous_profile: dict, execstarts: dict,
               dependencies: dict, now: datetime, component_candidates: dict | None = None) -> dict:
    validate_window(now)
    commit = _sha(candidate_commit)
    candidates = _component_candidates(commit, component_candidates)
    previous = validate_component_releases(previous_profile)
    if not isinstance(execstarts, dict) or set(execstarts) != set(CANDIDATE_UNITS):
        raise ValueError('effective ExecStart evidence must identify exactly both candidate units')
    blockers = dependency_blockers(dependencies)
    if blockers:
        raise ValueError('dependency gate blocked: ' + '; '.join(blockers))
    files = {f'/etc/systemd/system/{unit}.d/90-optimization-release.conf':
             render_dropin(unit, execstarts[unit], previous[unit], candidates[unit])
             for unit in CANDIDATE_UNITS}
    profile = candidate_profile(previous_profile, commit, component_candidates=candidates)
    return dict(version='realtime-postclose-optimization-plan.v1', candidate_commit=commit,
                component_candidates=candidates,
                server_time=now.isoformat(), restart_units=list(CANDIDATE_UNITS),
                files={**files, PROFILE_PATH: profile,
                       COLD_MARKER: dict(port=28769, unit=COLD_UNIT, commit=candidates[COLD_UNIT]),
                       WRITER_MARKER: dict(unit=WRITER_UNIT, commit=candidates[WRITER_UNIT])},
                monitor_path=MONITOR_PATH,
                monitor_target=f'/opt/data-platform/releases/{commit}/scripts/verify/monitor_realtime_production.py',
                profile=profile, unchanged_components={k: v for k, v in previous.items() if k not in CANDIDATE_UNITS},
                unmodified_component_count=35, dependency_evidence=dependencies,
                requires_executor_checks=['global_deployment_lock', 'exact_git_candidate_and_clean_checkout',
                                          'protected_process_baseline', 'writer_exclusive_cursor_checkpoint',
                                          'no_wal_source_or_original_mutation', 'rollback_manifest',
                                          'recheck_window_before_each_write', 'post_release_readonly_acceptance'])
