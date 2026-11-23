"""Restore the pre-trial restart policy after a successful checkpoint rollout.

No process restart, release switch, checkpoint rewrite or monitoring mutation.
Default is read-only validation; --execute writes only the reviewed drop-in.
"""
from contextlib import ExitStack
import argparse
import json
import os
from pathlib import Path

from deploy.realtime.linux import roll_checkpoint_recovery as roll


def final_config(current, commit, old_effective):
    if current != roll.candidate_config(commit):
        raise RuntimeError('trial drop-in changed; refuse overwrite')
    policies = [line.split('=', 1)[1] for line in old_effective.splitlines()
                if line.startswith('Restart=')]
    if not policies or policies[-1] != 'on-failure':
        raise RuntimeError('unreviewed previous restart policy')
    return current.replace('Restart=no\n', 'Restart=on-failure\n')


def policy_transaction(read, write, reload, verify, expected, final):
    if read() != expected:
        raise RuntimeError('trial configuration changed')
    try:
        write(final)
        reload()
        verify()
    except BaseException:
        write(expected)
        reload()
        raise


def finalize(evidence, tool_commit, execute=False):
    import fcntl
    root = Path(evidence)
    parent = Path('/var/lib/data-platform/realtime/deployment')
    if root.parent != parent or root.resolve() != root or not root.name.startswith('checkpoint-recovery-'):
        raise RuntimeError('unexpected rollout evidence directory')
    if os.geteuid() != 0 or roll.run(*roll.GIT, 'status', '--porcelain'):
        raise RuntimeError('root and clean acceptance checkout required')
    if roll.run(*roll.GIT, 'rev-parse', 'HEAD') != tool_commit or roll.run(*roll.GIT, 'rev-parse', 'origin/dev') != tool_commit:
        raise RuntimeError('exact pushed tool required')
    with ExitStack() as locks:
        for path in roll.LOCKS:
            handle = locks.enter_context(open(path, 'a+'))
            fcntl.flock(handle, fcntl.LOCK_EX | fcntl.LOCK_NB)
        manifest = json.loads((root/'manifest.json').read_text())
        accepted = json.loads((root/'acceptance.json').read_text())
        commit = manifest['target']
        if not accepted['passed'] or accepted['target'] != commit or accepted['rollback'] is not None:
            raise RuntimeError('rollout did not pass')
        current = roll.DROPIN.read_text()
        final = final_config(current, commit, (root/'old-effective-unit.txt').read_text())
        expected_state = accepted['candidate_after']
        def protect():
            if roll.states(roll.protected_names()) != manifest['before']['protected']:
                raise RuntimeError('protected baseline changed')
            if roll.states((roll.UNIT,))[roll.UNIT] != expected_state:
                raise RuntimeError('checkpoint no longer stable at accepted PID/release')
            if roll.run('systemctl', 'is-active', roll.TIMER) != 'active':
                raise RuntimeError('formal monitor unavailable')
            roll.subscription_gate(roll.metric_text())
            for unit, digest in manifest['configs'].items():
                if roll.sha(roll.run('systemctl', 'cat', unit).encode()) != digest:
                    raise RuntimeError('unrelated configuration changed')
            for path, value in manifest['frozen'].items():
                p = Path(path)
                if [str(p.resolve()), roll.sha(p.read_bytes())] != value:
                    raise RuntimeError('frozen configuration changed')
            for path, target in manifest['runtime_links'].items():
                if str(Path(path).resolve()) != target:
                    raise RuntimeError('shared runtime changed')
        protect()
        def verify():
            protect()
            if roll.run('systemctl', 'show', roll.UNIT, '-P', 'Restart') != 'on-failure':
                raise RuntimeError('restart policy not applied')
        result = {'target': commit, 'tool': tool_commit, 'executed': execute,
                  'changed_unit': roll.UNIT, 'process_restarted': False}
        if execute:
            roll.put(root/'trial-dropin-before-finalization.txt', current, 0o600)
            policy_transaction(roll.DROPIN.read_text, lambda data: roll.put(roll.DROPIN, data),
                               lambda: roll.run('systemctl', 'daemon-reload'), verify, current, final)
            result['checkpoint_state'] = roll.states((roll.UNIT,))[roll.UNIT]
            roll.put(root/'finalization.json', json.dumps(result, indent=2), 0o600)
        print(json.dumps(result))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--evidence', required=True)
    parser.add_argument('--tool-commit', required=True)
    parser.add_argument('--execute', action='store_true')
    args = parser.parse_args()
    finalize(args.evidence, args.tool_commit, args.execute)


if __name__ == '__main__':
    main()
