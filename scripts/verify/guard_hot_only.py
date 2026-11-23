"""Source prestart guard after explicit legacy/cold service retirement."""
import json
import os
from pathlib import Path
import re


def validate_retained_state(unit, state, release, config_sha256):
    """Also works at boot, before source/DC and consumer services have started."""
    from realtime.deployment.cold_retirement import actual_release
    if state['unit_sha256'] != config_sha256:
        raise RuntimeError('live component configuration mismatch:' + unit)
    if int(state['MainPID']) > 0 and state['ActiveState'] == 'active' and actual_release(state) != release:
        raise RuntimeError('live component release mismatch:' + unit)


def main():
    from realtime.deployment.cold_retirement import ACTIVE_UNITS, RETIRED_UNITS, load_manifest, retired_state
    from scripts.verify.acceptance_snapshot import process_state, bounded_bytes
    from scripts.verify.verify_legacy_platform_guard import verify
    if os.geteuid() != 0 or load_manifest() is None:
        raise RuntimeError('root and authorized hot-only contract required')
    document = json.loads(bounded_bytes('/etc/data-platform/realtime/hot-only-releases.json', 65536))
    profile = document['components']
    hashes = document['unit_config_sha256']
    if set(profile) != ACTIVE_UNITS or set(hashes) != ACTIVE_UNITS:
        raise RuntimeError('exact hot-only release inventory required')
    for unit in sorted(ACTIVE_UNITS):
        state = process_state(unit)
        validate_retained_state(unit, state, profile[unit], hashes[unit])
    for unit in sorted(RETIRED_UNITS):
        state = retired_state(unit)
        if state['ActiveState'] in ('active', 'activating') or int(state['MainPID']) > 0:
            raise RuntimeError('retired service unexpectedly active:' + unit)
    # Continue protecting unrelated historical services and their exact baseline.
    allowed = []
    for line in bounded_bytes('/etc/data-platform/realtime/qmt.env', 65536).decode().splitlines():
        key, sep, value = line.partition('=')
        if sep and key in ('DATA_PLATFORM_QMT_PREVIOUS_SOURCE_UNIT', 'DATA_PLATFORM_QMT_PREVIOUS_SOURCE_COMPANION_UNIT'):
            if not re.fullmatch(r'[A-Za-z0-9_.@-]+\.service', value):
                raise RuntimeError('previous source unit contract invalid')
            allowed.append(value)
    verify(Path('/etc/data-platform/realtime/legacy-platform.json'),
        Path('/var/lib/data-platform/realtime/deployment/legacy-platform-baseline.json'),
        allow_inactive_units=tuple(allowed))
    print(json.dumps(dict(status='HOT_ONLY_AND_UNRELATED_LEGACY_GUARD_PASS')))
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
