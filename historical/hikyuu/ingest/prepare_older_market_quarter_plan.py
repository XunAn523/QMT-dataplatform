"""Extend the reviewed market universe to 2020-2021 without touching 2022 receipts."""
import hashlib
import json
import os
from pathlib import Path
import uuid

from historical.hikyuu.ingest.market_minute_contract import expected_older_quarters, load_quarter_plan

PREVIOUS_SHA = '579ab228f75c337b973cb603afc7c24ddae45b8b642084ae330772920d722330'
PLAN_ROOT = Path('/data/projects/test_home/deliveries/historical/hikyuu_market_minute_plans')
REFERENCE = 'quarter_older_20200101_20211231.reference.json'


def canonical(value):
    return json.dumps(value, ensure_ascii=False, sort_keys=True, separators=(',', ':'), allow_nan=False).encode()


def derive(raw):
    prior = load_quarter_plan(raw, PREVIOUS_SHA)
    result = dict(prior)
    result['source_quarter_plan_sha256'] = PREVIOUS_SHA
    result['windows'] = expected_older_quarters()
    result['provisional_tasks'] = len(result['securities']) * len(result['windows'])
    result['limitations'] = list(prior.get('limitations', [])) + [
        '2022 was processed by the preceding plan; its unresolved tasks remain unresolved',
        'The universe is the preceding frozen catalog, not a newly proven complete market census',
    ]
    return result


def save_immutable(path, payload):
    path = Path(path)
    if path.is_symlink(): raise ValueError('Unexpected plan symlink')
    temporary = path.parent / ('.' + uuid.uuid4().hex + '.partial')
    try:
        with temporary.open('xb') as stream:
            stream.write(payload)
            stream.flush()
            os.fsync(stream.fileno())
        temporary.chmod(0o644)
        try: os.link(temporary, path)
        except FileExistsError:
            if path.is_symlink() or path.read_bytes() != payload: raise ValueError('Existing plan differs')
        fd = os.open(path.parent, os.O_RDONLY)
        try: os.fsync(fd)
        finally: os.close(fd)
    finally:
        temporary.unlink(missing_ok=True)


def main():
    if os.name != 'posix' or os.geteuid() != 0: raise ValueError('Linux root required')
    previous = PLAN_ROOT / ('quarter_plan_' + PREVIOUS_SHA + '.json')
    if previous.is_symlink() or not previous.is_file(): raise ValueError('Previous reviewed plan missing')
    plan = derive(previous.read_bytes())
    payload = canonical(plan)
    sha = hashlib.sha256(payload).hexdigest()
    load_quarter_plan(payload, sha)
    save_immutable(PLAN_ROOT / ('quarter_plan_' + sha + '.json'), payload)
    reference = dict(schema='terminal-older-quarter-plan-reference-v1', plan_sha256=sha,
                     previous_plan_sha256=PREVIOUS_SHA, start='20200101', end='20211231')
    save_immutable(PLAN_ROOT / REFERENCE, canonical(reference))
    print(json.dumps(dict(status='OLDER_QUARTER_PLAN_PREPARED', plan_sha256=sha,
                          start='20200101', end='20211231', securities=len(plan['securities']),
                          quarters=len(plan['windows']), provisional_tasks=plan['provisional_tasks'],
                          source_2022='PREVIOUS_PLAN_UNRESOLVED_RETAINED',
                          volume_policy='SOURCE_UNCHANGED', production_writes=False)), flush=True)


if __name__ == '__main__':
    main()
