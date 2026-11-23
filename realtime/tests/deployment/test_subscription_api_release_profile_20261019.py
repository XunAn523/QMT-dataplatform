from copy import deepcopy
import json
from pathlib import Path

import pytest

from deploy.realtime.linux import reconcile_subscription_api_profile_20261019 as tool


def baseline():
    root = Path(__file__).resolve().parents[3]
    previous = json.loads((root / 'deployment/realtime/component-release-profile-20261015-before-optimization.json').read_text())
    compat = {unit: previous['components'][unit] for unit in (*tool.API_UNITS, tool.WRITER)}
    return previous, compat


def test_approved_api_only_reconciliation_preserves_other_35_versions():
    previous, compat = baseline()
    saved = deepcopy(previous), deepcopy(compat)
    profile, marker = tool.proposed_profiles(previous, compat)
    assert (previous, compat) == saved
    assert len(profile['components']) == 37
    changed = {unit for unit in previous['components'] if profile['components'][unit] != previous['components'][unit]}
    assert changed == set(tool.API_UNITS)
    assert all(profile['components'][unit] == tool.APPROVED_API for unit in tool.API_UNITS)
    assert marker[tool.WRITER] == compat[tool.WRITER]


def test_registry_repair_accepts_reviewed_release_but_not_arbitrary_runtime():
    previous, compat = baseline()
    profile, _ = tool.proposed_profiles(previous, compat)
    expected = tool.validate_component_releases(profile)
    actual = dict(expected)
    assert tool.component_release_check(previous['components'], actual)['status'] == 'FAIL'
    assert tool.component_release_check(expected, actual)['status'] == 'PASS'
    actual['data-platform-realtime-qmt-source.service'] = 'f' * 40
    assert tool.component_release_check(expected, actual)['status'] == 'FAIL'
    actual = dict(expected)
    actual[tool.API_UNITS[0]] = tool.PREVIOUS_API
    assert tool.component_release_check(expected, actual)['status'] == 'FAIL'


@pytest.mark.parametrize('drift', ['api', 'compat_api', 'writer', 'unknown_unit'])
def test_unreviewed_baseline_drift_is_rejected(drift):
    previous, compat = baseline()
    if drift == 'api':
        previous['components'][tool.API_UNITS[0]] = 'f' * 40
    elif drift == 'compat_api':
        compat[tool.API_UNITS[0]] = 'f' * 40
    elif drift == 'writer':
        compat[tool.WRITER] = 'f' * 40
    else:
        previous['components']['unknown.service'] = tool.PREVIOUS_API
    with pytest.raises(ValueError):
        tool.proposed_profiles(previous, compat)
