from datetime import datetime, timedelta
import hashlib
from pathlib import Path
import json
import tempfile
import unittest
from types import SimpleNamespace
from unittest.mock import Mock, patch

from historical.hikyuu.ingest import reference_daily_coordination as module
from historical.hikyuu.ingest.daily_automation import ZONE


class ReferenceConfigurationTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.root = Path(self.temp.name)
        self.marker = self.root / 'marker'
        self.commit = 'a' * 40
        self.marker.write_text(self.commit)
        self.files = {'launcher.sh': b'launcher', 'reference.py': b'reference'}
        self.hashes = {}
        for name, payload in self.files.items():
            (self.root / name).write_bytes(payload)
            self.hashes[name] = hashlib.sha256(payload).hexdigest()
        self.timer = dict(LoadState='loaded', ActiveState='active', UnitFileState='enabled')
        self.service = dict(LoadState='loaded', ActiveState='inactive')
        self.state = dict(ActiveState='inactive', Result='success', ExecMainStatus='0',
                          ExecMainStartTimestampMonotonic='123', ExecMainExitTimestampMonotonic='456')
        self.unit = ('[Service]\nExecStart=' + str(self.root / 'deploy/historical/hikyuu/linux/hikyuu-daily-incremental.sh') + '\n')
        self.timer_unit = ('[Timer]\nOnCalendar=Mon..Fri *-*-* 15:30:00 Asia/Shanghai\n'
                           'Unit=hikyuu-daily-incremental.service\n')
        self.git_ok = True
        self.patches = [patch.object(module, 'REPO', self.root), patch.object(module, 'MARKER', self.marker),
                        patch.object(module, 'REVIEWED_COMMIT', self.commit), patch.object(module, 'REVIEWED_FILES', self.hashes),
                        patch.object(module, '_properties', side_effect=self.properties), patch.object(module, '_run', side_effect=self.fake_run)]
        for item in self.patches: item.start()
        self.addCleanup(self.cleanup)

    def cleanup(self):
        for item in reversed(self.patches): item.stop()
        self.temp.cleanup()

    def properties(self, unit, keys):
        source = self.timer if unit == module.LEGACY_TIMER else (self.state if 'Result' in keys else self.service)
        return {key:source[key] for key in keys}

    def fake_run(self, args):
        if args[0] == 'git':
            if 'show' in args:
                name=args[-1].split(':', 1)[1]
                return SimpleNamespace(returncode=0, stdout=self.files[name].decode())
            return SimpleNamespace(returncode=0 if self.git_ok else 1, stdout='')
        if args[:2] == ['systemctl','cat']:
            return SimpleNamespace(returncode=0, stdout=self.unit if args[-1] == module.LEGACY_SERVICE else self.timer_unit)
        if args[:2] == ['systemctl','show']:
            return SimpleNamespace(returncode=0, stdout='oneshot\n')
        raise AssertionError(args)

    def test_reviewed_reference_only_configuration_passes(self):
        self.assertTrue(module.verify_reference_configuration())

    def test_changed_source_or_unreviewed_paths_are_rejected(self):
        (self.root/'reference.py').write_text('unexpected change')
        with self.assertRaisesRegex(module.ReferenceCoordinationError, 'REFERENCE_SOURCE_CHANGED'):
            module.verify_reference_configuration()
        (self.root/'reference.py').write_bytes(self.files['reference.py'])
        self.git_ok = False
        with self.assertRaisesRegex(module.ReferenceCoordinationError, 'REFERENCE_REVIEWED_PATHS_CHANGED'):
            module.verify_reference_configuration()

    def test_extra_unit_hook_or_changed_calendar_is_rejected(self):
        self.unit += 'ExecStartPre=/usr/bin/something\n'
        with self.assertRaisesRegex(module.ReferenceCoordinationError, 'REFERENCE_UNIT_CHANGED'):
            module.verify_reference_configuration()
        self.unit = self.unit.split('ExecStartPre=')[0]
        self.timer_unit = self.timer_unit.replace('15:30:00', '14:30:00')
        with self.assertRaisesRegex(module.ReferenceCoordinationError, 'REFERENCE_TIMER_CHANGED'):
            module.verify_reference_configuration()

    def test_disabled_timer_only_allowed_if_service_inactive(self):
        self.timer.update(ActiveState='inactive', UnitFileState='disabled')
        self.assertFalse(module.verify_reference_configuration())
        self.service['ActiveState'] = 'active'
        with self.assertRaisesRegex(module.ReferenceCoordinationError, 'REFERENCE_UNSCHEDULED_ACTIVE'):
            module.verify_reference_configuration()

    def test_partial_timer_state_is_rejected(self):
        self.timer['ActiveState'] = 'inactive'
        with self.assertRaisesRegex(module.ReferenceCoordinationError, 'REFERENCE_TIMER_PARTIAL_STATE'):
            module.verify_reference_configuration()

    def test_root_reviewed_new_commit_checks_git_and_live_files(self):
        new_commit='b'*40
        self.marker.write_text(new_commit)
        config=Mock()
        config.is_symlink.return_value=False
        config.is_file.return_value=True
        config.stat.return_value=SimpleNamespace(st_uid=0, st_mode=0o100600, st_size=100)
        config.read_text.return_value=json.dumps(dict(schema='hikyuu-reference-review-v1',
                                                      commit=new_commit, files=self.hashes))
        with patch.object(module, 'REVIEW_CONFIG', config):
            self.assertTrue(module.verify_reference_configuration())
            config.stat.return_value.st_mode=0o100666
            with self.assertRaisesRegex(module.ReferenceCoordinationError, 'PERMISSIONS'):
                module.verify_reference_configuration()

    def test_new_review_does_not_accept_hash_not_in_commit(self):
        new_commit='b'*40
        self.marker.write_text(new_commit)
        config=Mock()
        config.is_symlink.return_value=False
        config.is_file.return_value=True
        config.stat.return_value=SimpleNamespace(st_uid=0, st_mode=0o100600, st_size=100)
        wrong=dict(self.hashes)
        wrong['reference.py']='0'*64
        config.read_text.return_value=json.dumps(dict(schema='hikyuu-reference-review-v1',
                                                      commit=new_commit, files=wrong))
        with patch.object(module, 'REVIEW_CONFIG', config):
            with self.assertRaisesRegex(module.ReferenceCoordinationError, 'COMMIT_MISMATCH'):
                module.verify_reference_configuration()

    def test_isolated_release_accepts_pinned_archive_and_rejects_drift(self):
        new_commit='b'*40
        self.marker.write_text(new_commit)
        base=self.root/'opt'/'data-platform'/'hikyuu'/'daily_releases'
        release=base/new_commit
        name='historical/hikyuu/migration/run_hikyuu_reference_daily.py'
        source=release/'code'/name
        source.parent.mkdir(parents=True)
        source.write_bytes(b'reference code\n')
        launcher=release/'run.py'
        launcher.write_bytes(b'launcher\n')
        hashes={name:hashlib.sha256(source.read_bytes()).hexdigest()}
        manifest=release/'release.json'
        manifest.write_text(json.dumps(dict(commit=new_commit, repository=str(self.root), files=hashes)),
                            encoding='utf-8')
        sdk_base=self.root/'opt'/'data-platform'/'hikyuu'/'reference_sdks'
        sdk=str(sdk_base)+'/round2-'+'a'*64
        config=Mock()
        config.is_symlink.return_value=False
        config.is_file.return_value=True
        config.stat.return_value=SimpleNamespace(st_uid=0, st_mode=0o100600, st_size=100)
        config.read_text.return_value=json.dumps(dict(
            schema='hikyuu-reference-release-v1', commit=new_commit, release_root=str(release),
            sdk_root=sdk, launcher_sha256=hashlib.sha256(launcher.read_bytes()).hexdigest(),
            manifest_sha256=hashlib.sha256(manifest.read_bytes()).hexdigest()))
        python=self.root/'python'
        self.unit=('[Service]\nExecStart='+str(python)+' -u '+str(launcher)+
                   ' run_hikyuu_reference_daily --execute --directory-round2'
                   ' --directory-round2-sdk-root '+sdk+' --scoped-reference-updates\n')
        with patch.object(module,'REVIEW_CONFIG',config), patch.object(module,'RELEASE_BASE',base), \
             patch.object(module,'SDK_BASE',sdk_base), patch.object(module,'REFERENCE_PYTHON',python), \
             patch.object(module,'_protected',return_value=True), \
             patch.object(module,'_archive_hashes',return_value=hashes):
            self.assertTrue(module.verify_reference_configuration())
            source.write_bytes(b'changed\n')
            with self.assertRaisesRegex(module.ReferenceCoordinationError, 'RELEASE_CHANGED'):
                module.verify_reference_configuration()


class FakeClock:
    def __init__(self, day=6):
        self.mono = 1_000_000.0
        self.current = datetime(2026,11,day,15,30,tzinfo=ZONE)
    def clock(self): return self.mono
    def now(self): return self.current
    def sleep(self, seconds):
        self.mono += seconds
        self.current += timedelta(seconds=seconds)


def state(active, start, end, result='success', status='0'):
    return dict(ActiveState=active, start_us=int(start*1_000_000), exit_us=int(end*1_000_000),
                Result=result, ExecMainStatus=status)


class ReferenceWaitTests(unittest.TestCase):
    def test_systemd_timestamp_properties_are_parsed_as_microseconds(self):
        values = ('ActiveState=inactive\nResult=success\nExecMainStatus=0\n'
                  'ExecMainStartTimestampMonotonic=4047433015043\n'
                  'ExecMainExitTimestampMonotonic=4047786730417\n')
        with patch.object(module,'_run',return_value=SimpleNamespace(returncode=0,stdout=values)):
            result = module.reference_state()
        self.assertEqual(result['start_us'],4047433015043)
        self.assertEqual(result['exit_us'],4047786730417)

    def test_previous_day_is_not_accepted_and_today_is_waited_to_completion(self):
        clock = FakeClock()
        observations = [state('inactive',900_000,900_300),
                        state('activating',1_000_005,0),
                        state('inactive',1_000_005,1_000_009)]
        with patch.object(module,'verify_reference_configuration',return_value=True) as verify, \
             patch.object(module,'reference_state',side_effect=observations):
            result = module.wait_for_reference(stop=lambda:False, clock=clock.clock,
                                                sleep=clock.sleep, now=clock.now)
        self.assertEqual(result,'REFERENCE_RUN_FINISHED')
        self.assertEqual(clock.mono,1_000_010)
        self.assertEqual(verify.call_count,2)

    def test_failed_or_stalled_reviewed_reference_reports_fallback(self):
        clock = FakeClock()
        with patch.object(module,'verify_reference_configuration',return_value=True), \
             patch.object(module,'reference_state',return_value=state('failed',1_000_000,1_000_001,'exit-code','1')):
            result = module.wait_for_reference(stop=lambda:False,clock=clock.clock,sleep=clock.sleep,now=clock.now)
            self.assertEqual(result, 'REFERENCE_RUN_FAILED')
        clock = FakeClock()
        with patch.object(module,'verify_reference_configuration',return_value=True), \
             patch.object(module,'reference_state',return_value=state('inactive',900_000,900_300)):
            result = module.wait_for_reference(stop=lambda:False,clock=clock.clock,sleep=clock.sleep,now=clock.now,timeout=10)
            self.assertEqual(result, 'REFERENCE_RUN_NOT_FINISHED')

    def test_timer_disabled_after_failure_remains_a_reported_fallback(self):
        clock = FakeClock()
        with patch.object(module, 'verify_reference_configuration', side_effect=[True, False]), \
             patch.object(module, 'reference_state', return_value=state('failed',1_000_000,1_000_001,'exit-code','1')):
            result = module.wait_for_reference(stop=lambda:False, clock=clock.clock, sleep=clock.sleep, now=clock.now)
            self.assertEqual(result, 'REFERENCE_TIMER_DISABLED')

    def test_unverified_reference_change_still_fails_closed(self):
        clock = FakeClock()
        with patch.object(module, 'verify_reference_configuration',
                          side_effect=[True, module.ReferenceCoordinationError('REFERENCE_SOURCE_CHANGED')]), \
             patch.object(module, 'reference_state', return_value=state('failed',1_000_000,1_000_001,'exit-code','1')):
            with self.assertRaisesRegex(module.ReferenceCoordinationError, 'REFERENCE_SOURCE_CHANGED'):
                module.wait_for_reference(stop=lambda:False, clock=clock.clock, sleep=clock.sleep, now=clock.now)

    def test_weekends_do_not_wait_for_weekday_reference_timer(self):
        clock = FakeClock(day=7)
        with patch.object(module,'verify_reference_configuration',return_value=True), \
             patch.object(module,'reference_state') as inspect:
            self.assertEqual(module.wait_for_reference(stop=lambda:False,clock=clock.clock,
                                                       sleep=clock.sleep,now=clock.now),
                             'REFERENCE_WEEKEND_NOT_SCHEDULED')
        inspect.assert_not_called()


if __name__ == '__main__': unittest.main()
