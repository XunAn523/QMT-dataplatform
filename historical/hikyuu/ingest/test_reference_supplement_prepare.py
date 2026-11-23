from pathlib import Path
import sys
import tempfile
import unittest
from unittest.mock import Mock, patch

ROOT=Path(__file__).resolve().parents[3]
sys.path.insert(0, str(ROOT/'historical/hikyuu/migration'))
import reference_supplement_prepare as module
from historical.hikyuu.ingest.test_daily_market_supplement_manifest import SupplementManifestTests, sha
from historical.hikyuu.ingest.test_daily_market_supplement_calendar import SupplementCalendarTests


class ReferenceSupplementPrepareTests(unittest.TestCase):
    def test_verified_directory_and_accepted_ack_bind_the_original_calendar(self):
        fixture=SupplementCalendarTests()
        fixture.setUp()
        additions=[dict(market='BJ',code='920085',type=11,valid=1,startDate=20261106)]
        with tempfile.TemporaryDirectory(dir=ROOT) as folder:
            root=Path(folder)
            with patch.object(module,'verified_additions',return_value=additions):
                result=module.prepare_verified_discovery(root,'/verified',Mock(),
                    fixture.fixture.old,sha(fixture.fixture.old),[fixture.ack],
                    [fixture.fixture.calendar],plan_root=root/'plans',
                    calendar_root=root/'calendars',manifest_root=root/'manifests')
            self.assertEqual(result['symbols'],['920085.BJ'])
            self.assertFalse(result['historical_asof_verified'])

    def test_only_verified_recovery_evidence_builds_a_supplement(self):
        fixture=SupplementManifestTests()
        fixture.setUp()
        additions=[dict(market='BJ',code='920085',type=11,valid=1,startDate=20261106)]
        recovery=dict(status='DIRECTORY_RETRY_VERIFIED',result_report_directory='/verified')
        with tempfile.TemporaryDirectory(dir=ROOT) as folder:
            root=Path(folder)
            with patch.object(module,'verified_additions',return_value=additions) as verified:
                result=module.prepare_recovery_supplement(root,recovery,Mock(),fixture.old,sha(fixture.old),
                    fixture.calendar,sha(fixture.calendar),plan_root=root/'plans',
                    calendar_root=root/'calendars',manifest_root=root/'manifests')
            self.assertEqual(result['symbols'],['920085.BJ'])
            verified.assert_called_once()
            with self.assertRaisesRegex(ValueError,'not verified'):
                module.prepare_recovery_supplement(root,dict(status='FAILED'),Mock(),fixture.old,sha(fixture.old),
                    fixture.calendar,sha(fixture.calendar),plan_root=root/'plans',
                    calendar_root=root/'calendars',manifest_root=root/'manifests')


if __name__=='__main__':
    unittest.main()
