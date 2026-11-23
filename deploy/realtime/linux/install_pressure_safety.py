"""Install ONLY pressure admission policy and the approved tool entrypoint.

No timers, unit changes, production runtime links, reloads or restarts.
Run from a Git-built immutable release as root, with the full release commit.
"""
import argparse
import hashlib
import json
import os
from pathlib import Path
import re
import subprocess


def atomic(path, content, mode=0o644):
    temp = path.with_name(path.name + '.pressure-new')
    with temp.open('x') as stream:
        stream.write(content)
    temp.chmod(mode)
    temp.replace(path)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument('--commit', required=True)
    args = parser.parse_args()
    if os.geteuid() != 0 or not re.fullmatch('[a-f0-9]{40}', args.commit):
        raise SystemExit('root and full commit required')
    release = Path('/opt/data-platform/releases') / args.commit
    if Path(__file__).resolve() != release/'deploy/realtime/linux/install_pressure_safety.py':
        raise SystemExit('must execute the Git-built immutable release')
    if (release/'.data-platform-release-commit').read_text().strip() != args.commit:
        raise SystemExit('release commit mismatch')
    evidence = Path('/var/lib/data-platform/realtime/deployment') / ('pressure-safety-' + args.commit)
    evidence.mkdir(parents=True, exist_ok=False)
    policy_path = Path('/etc/data-platform/realtime/pressure-policy.json')
    entry = Path('/usr/local/bin/data-platform-pressure')
    targets = [policy_path, entry]
    before = {str(p): p.read_bytes() if p.exists() else None for p in targets}
    for p in targets:
        if before[str(p)] is not None:
            (evidence/(p.name+'.backup')).write_bytes(before[str(p)])
    policy = dict(mode='disabled-production',
                  production_machine_id=Path('/etc/machine-id').read_text().strip(),
                  release_commit=args.commit, reason='Production WS first: no on-host preparation or replay')
    wrapper = ('#!/bin/sh\nset -eu\nexport PYTHONDONTWRITEBYTECODE=1\n'
               f'cd {release}\n'
               f'export PYTHONPATH={release}\n'
               'exec /opt/data-platform/venv-realtime-core/bin/python -m scripts.verify.stress_real_market "$@"\n')
    try:
        atomic(policy_path, json.dumps(policy, indent=2)+'\n')
        atomic(entry, wrapper, 0o755)
        # Both modes must reject BEFORE attempting the deliberately absent input.
        results = []
        for prepare in (False, True):
            output = evidence / ('must-not-exist-' + str(prepare))
            command = [str(entry), '--archive-root', '/var/lib/data-platform/pressure-input/missing',
                       '--out', '/var/lib/data-platform/realtime/pressure-acceptance/'+output.name,
                       '--day', '2026-09-30', '--worker-release', str(release),
                       '--original-release', str(release), '--stream-release', str(release)]
            if prepare: command.append('--prepare-only')
            result = subprocess.run(command, capture_output=True, text=True, timeout=5)
            out = Path(command[command.index('--out')+1])
            passed = result.returncode != 0 and 'production host: sample preparation and replay disabled' in result.stderr and not out.exists()
            results.append(dict(prepare_only=prepare, denied_before_io=passed, returncode=result.returncode))
        if not all(r['denied_before_io'] for r in results):
            raise RuntimeError('production deny gate failed')
        report = dict(passed=True, commit=args.commit, policy=policy, checks=results,
                      services_restarted=False, timers_created=False)
        data = (json.dumps(report, indent=2)+'\n').encode()
        (evidence/'installation.json').write_bytes(data)
        (evidence/'installation.json.sha256').write_text(hashlib.sha256(data).hexdigest()+'  installation.json\n')
        print(json.dumps(report))
    except BaseException:
        for p in targets:
            original = before[str(p)]
            if original is None:
                p.unlink(missing_ok=True)
            else:
                atomic(p, original.decode(), 0o755 if p == entry else 0o644)
        raise


if __name__ == '__main__': main()
