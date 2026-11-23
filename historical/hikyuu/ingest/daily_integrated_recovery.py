"""Identity-bound status for the recovery phase of one daily run."""
from datetime import date
import json
import re
import time

SCHEMA = 'daily-integrated-recovery-v1'
NAME = 'integrated-recovery.json'
STATES = ('RUNNING', 'VERIFIED', 'INCOMPLETE')


def make_status(day, plan_sha, run_id, state, *, planner_exit=None, manager_exit=None,
                base_verified=None, reference_finished=None):
    if not isinstance(day, str) or date.fromisoformat(day).isoformat() != day:
        raise ValueError('Invalid integrated recovery day')
    if not isinstance(plan_sha, str) or not re.fullmatch(r'[0-9a-f]{64}', plan_sha):
        raise ValueError('Invalid integrated recovery plan')
    if not isinstance(run_id, str) or not re.fullmatch(r'[0-9a-f]{32}', run_id):
        raise ValueError('Invalid daily producer run')
    if state not in STATES:
        raise ValueError('Invalid integrated recovery state')
    if state == 'RUNNING':
        if any(x is not None for x in (planner_exit, manager_exit, base_verified, reference_finished)):
            raise ValueError('Running phase cannot have final exit codes')
    elif (type(planner_exit) is not int or type(manager_exit) is not int
          or type(base_verified) is not bool or type(reference_finished) is not bool):
        raise ValueError('Missing recovery exit codes')
    elif (state == 'VERIFIED') != (planner_exit == 0 and manager_exit == 0 and base_verified and reference_finished):
        raise ValueError('Recovery result conflicts with exit codes')
    return dict(schema=SCHEMA, trade_day=day, plan_sha256=plan_sha, producer_run_id=run_id, state=state,
                planner_exit=planner_exit, manager_exit=manager_exit,
                base_verified=base_verified, reference_finished=reference_finished)


def decode(raw, day, plan_sha, run_id):
    if not isinstance(raw, bytes) or len(raw) > 4096:
        raise ValueError('Invalid integrated recovery marker')
    value = json.loads(raw)
    if not isinstance(value, dict) or set(value) != {
            'schema', 'trade_day', 'plan_sha256', 'producer_run_id', 'state', 'planner_exit', 'manager_exit',
            'base_verified', 'reference_finished'}:
        raise ValueError('Invalid integrated recovery marker')
    expected = make_status(day, plan_sha, run_id, value['state'], planner_exit=value['planner_exit'],
                           manager_exit=value['manager_exit'], base_verified=value['base_verified'],
                           reference_finished=value['reference_finished'])
    if value != expected:
        raise ValueError('Integrated recovery identity differs')
    return value


def complete(base_summary, reference_status, recovery):
    return (base_summary.get('missing') == 0 and base_summary.get('review') == 0
            and reference_status == 'REFERENCE_RUN_FINISHED'
            and recovery.get('state') == 'VERIFIED')


def accepts_prior_finished(value, day, *, integrated):
    if not isinstance(value, dict) or value.get('trade_day') != day:
        return False
    if not integrated:
        return value.get('status') in ('VERIFIED','COMPLETED_WITH_REVIEW','COMPLETED_WITH_SUSPENSIONS')
    if value.get('status') not in ('VERIFIED','COMPLETED_WITH_SUSPENSIONS'):
        return False
    result = value.get('integrated_recovery')
    try:
        return (isinstance(result,dict) and decode(json.dumps(result).encode(),day,
                result['plan_sha256'],result['producer_run_id'])['state'] == 'VERIFIED')
    except (KeyError,ValueError,TypeError):
        return False


def await_outcome(read_marker, capture, *, day, plan_sha, run_id, check_day,
                  deadline, clock=time.monotonic, sleep=time.sleep):
    """Wait for this producer's marker, and capture only while the server holds leases."""
    start_deadline = min(deadline, clock() + 600)
    seen = False
    while clock() < deadline and check_day() == day:
        read_started = clock()
        try:
            status = decode(read_marker(), day, plan_sha, run_id)
        except (OSError, ValueError, TypeError):
            blocked = clock() - read_started
            if not seen and blocked >= 30:
                start_deadline = min(deadline, start_deadline + blocked)
            if not seen and clock() >= start_deadline:
                raise TimeoutError('Daily integrated recovery handshake unavailable')
            sleep(5)
            continue
        seen = True
        if status['state'] == 'VERIFIED':
            return status
        if status['state'] == 'INCOMPLETE':
            raise RuntimeError('Daily integrated recovery incomplete')
        capture()
        sleep(5)
    raise TimeoutError('Daily integrated recovery did not finish')
