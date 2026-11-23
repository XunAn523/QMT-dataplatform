import unittest
from unittest.mock import patch

from reference_release_units import OLD, prepare_upgrade, render_unit, render_upgrade_unit


COMMIT = 'a' * 40
SDK = '/opt/data-platform/hikyuu/reference_sdks/round2-' + 'b' * 64
UNIT = ('[Service]\nType=oneshot\nProtectSystem=strict\n'
        'ExecCondition=/usr/bin/test -x ' + OLD + '\nExecStart=' + OLD + '\n')


class ReferenceReleaseUnitTests(unittest.TestCase):
    def test_pinned_unit_keeps_hardening_and_replaces_only_reviewed_execution(self):
        result = render_unit(UNIT, COMMIT, SDK)
        self.assertIn('ProtectSystem=strict\n', result)
        self.assertNotIn('ExecCondition=', result)
        self.assertIn('/daily_releases/' + COMMIT + '/run.py run_hikyuu_reference_daily', result)
        self.assertIn('--directory-round2-sdk-root ' + SDK, result)
        self.assertIn('--scoped-reference-updates', result)
        self.assertIn('ExecStart=', render_unit(UNIT.replace('ExecCondition=/usr/bin/test -x ' + OLD + '\n', ''), COMMIT, SDK))

    def test_drift_and_injection_are_rejected(self):
        for value in (UNIT + 'ExecStartPre=/bin/true\n', UNIT.replace('oneshot', 'simple'),
                      UNIT + 'ExecStart=/bin/true\n'):
            with self.assertRaises(ValueError):
                render_unit(value, COMMIT, SDK)
        with self.assertRaises(ValueError):
            render_unit(UNIT, COMMIT, SDK + ' extra')

    def test_upgrade_preserves_hardening_and_checks_previous_release(self):
        previous = 'c' * 40
        installed = render_unit(UNIT, previous, SDK)
        upgraded = render_upgrade_unit(installed, previous, COMMIT, SDK)
        self.assertIn('ProtectSystem=strict\n', upgraded)
        self.assertIn('/daily_releases/' + COMMIT + '/run.py', upgraded)
        self.assertNotIn('/daily_releases/' + previous + '/run.py', upgraded)
        for bad in (installed + 'ExecStartPre=/bin/true\n',
                    installed.replace(previous, 'd' * 40),
                    installed.replace('Type=oneshot', 'Type=simple')):
            with self.assertRaises(ValueError):
                render_upgrade_unit(bad, previous, COMMIT, SDK)
        with self.assertRaises(ValueError):
            render_upgrade_unit(installed, previous, previous, SDK)

    def test_prepare_upgrade_checks_the_reviewed_configuration(self):
        previous = 'c' * 40
        unit = render_unit(UNIT, previous, SDK)
        config = dict(schema='hikyuu-reference-release-v1', commit=previous,
                      release_root='/opt/data-platform/hikyuu/daily_releases/' + previous,
                      sdk_root=SDK, launcher_sha256='d' * 64, manifest_sha256='e' * 64)
        with patch('reference_release_units.render_config', return_value={'commit': COMMIT}) as render:
            result, target_config = prepare_upgrade(unit, config, previous, COMMIT, '/release')
            self.assertIn('/daily_releases/' + COMMIT + '/run.py', result)
            self.assertEqual(target_config['commit'], COMMIT)
            render.assert_called_once_with(COMMIT, SDK, '/release')
            for changed in (dict(config, commit='f' * 40), dict(config, sdk_root=None),
                            dict(config, launcher_sha256='invalid')):
                with self.assertRaises(ValueError):
                    prepare_upgrade(unit, changed, previous, COMMIT, '/release')


if __name__ == '__main__':
    unittest.main()
