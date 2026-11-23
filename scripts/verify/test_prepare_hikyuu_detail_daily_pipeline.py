import datetime as dt
import json
from pathlib import Path
import tempfile
from types import SimpleNamespace
import unittest
from unittest.mock import patch

import prepare_hikyuu_detail_daily_pipeline as p


class DailyPipelineTests(unittest.TestCase):
    def test_capture_zero_exit_does_not_hide_incomplete_receipt(self):
        with tempfile.TemporaryDirectory() as folder:
            root=Path(folder)
            (root/'report.json').write_bytes(p.canonical(dict(plan_sha256='a'*64)))
            with patch.object(p.subprocess,'run',return_value=SimpleNamespace(returncode=0)) as child, \
                 patch.object(p,'capture_scope',side_effect=ValueError('incomplete capture')):
                with self.assertRaisesRegex(ValueError,'incomplete capture'):
                    p.capture_day(dt.date(2026,10,28),root,'python')
                self.assertIn('--resume',child.call_args.args[0])
                self.assertIn(str(root),child.call_args.args[0])

    def test_capture_report_required_even_if_process_succeeds(self):
        with tempfile.TemporaryDirectory() as folder,patch.object(p.subprocess,'run',return_value=SimpleNamespace(returncode=0)):
            with self.assertRaisesRegex(ValueError,'complete report'):
                p.capture_day(dt.date(2026,10,28),Path(folder),'python')

    def test_pipeline_pins_fresh_screen_and_target_results(self):
        day=dt.date(2026,10,28)
        source_sha='a'*64
        screen_sha='b'*64
        result=dict(blocked_units=0,plan_sha256='c'*64,units=2,candidate_rows=3,blocked_examples=[],target_states={'EXACT_REUSABLE':2},new_rows_if_published=0)
        screened=dict(screening_sha256=screen_sha,groups={'EQUITY:TIMELINE':{'READY_FOR_TARGET_RECHECK':1}})
        with tempfile.TemporaryDirectory() as folder:
            root=Path(folder)
            source=root/'source'
            output=root/'output'
            source.mkdir()
            output.mkdir()
            with patch.object(p,'capture_scope',return_value={'SH600030':{}}), \
                 patch.object(p,'screen',return_value=screened) as screen, \
                 patch.object(p,'candidates',return_value=[{'identity':'SH600030'}]) as candidate, \
                 patch.object(p,'build',return_value=result) as build:
                report=p.pipeline(day,source,output,object(),object(),source_sha)
            self.assertEqual(report['status'],'TDX_DETAIL_DAILY_PIPELINE_PREPARED_NO_WRITES')
            self.assertFalse(report['production_writes'])
            self.assertFalse(report['publication_authorized'])
            self.assertEqual(report['target_plan_sha256'],'c'*64)
            self.assertEqual(report['target_states'],{'EXACT_REUSABLE':2})
            self.assertEqual(report['new_rows_if_published'],0)
            self.assertEqual(screen.call_args.args[2:],(20261028,source_sha))
            self.assertEqual(candidate.call_args.args[2:],(20261028,source_sha,screen_sha))
            self.assertEqual(build.call_args.args[-3:],(20261028,source_sha,screen_sha))
            self.assertTrue((output/'screening'/'report.json').is_file())
            self.assertTrue((output/'target-preflight'/'report.json').is_file())

    def test_blocked_target_is_not_prepared_or_authorized(self):
        with tempfile.TemporaryDirectory() as folder:
            root=Path(folder)
            output=root/'out'
            output.mkdir()
            with patch.object(p,'capture_scope',return_value={'SH600030':{}}), \
                 patch.object(p,'screen',return_value=dict(screening_sha256='b'*64,groups={})), \
                 patch.object(p,'candidates',return_value=[{}]), \
                 patch.object(p,'build',return_value=dict(blocked_units=1,plan_sha256='c'*64,units=1,candidate_rows=0,blocked_examples=[{'reason':'conflict'}],target_states={'CONFLICT':1},new_rows_if_published=0)):
                report=p.pipeline(dt.date(2026,10,28),root,output,object(),object(),'a'*64)
            self.assertEqual(report['status'],'TDX_DETAIL_DAILY_PIPELINE_BLOCKED_NO_WRITES')
            self.assertFalse(report['publication_authorized'])

    def test_capture_directory_is_day_specific_and_reusable(self):
        with tempfile.TemporaryDirectory() as folder:
            parent=Path(folder)
            first=p.source_directory(parent,dt.date(2026,10,28))
            self.assertEqual(first,p.source_directory(parent,dt.date(2026,10,28)))
            self.assertNotEqual(first,p.source_directory(parent,dt.date(2026,10,27)))

    def test_rehearsal_must_match_date_plan_count_and_all_checks(self):
        sha='a'*64
        value=dict(status='TDX_DETAIL_CAPTURED_SAMPLE_ISOLATED_VERIFIED_NO_PRODUCTION_WRITES',
                   production_writes=False,scratch_removed=True,scratch_writes=True,
                   source_evidence=dict(day=20261027,plan_sha256=sha,candidate_files_verified=2,sample_units=[{},{}]),
                   publication_recovery_probe=dict(plan_sha256=sha,sample_units=2,resumed={'REUSED':1,'INSERTED':1},
                                                   replay={'REUSED':2},cross_account='CHENHAO_SQL_MULTISET_VERIFIED'),
                   checks={k:dict(source_multiset_verified=True,duplicates_preserved=True) for k in ('before_merge','after_merge')})
        p.verify_rehearsal(value,20261027,sha,2)
        value['source_evidence']['day']=20261026
        with self.assertRaisesRegex(ValueError,'did not verify'): p.verify_rehearsal(value,20261027,sha,2)
        value['source_evidence']['day']=20261027
        value['checks']['after_merge']['duplicates_preserved']=False
        with self.assertRaisesRegex(ValueError,'did not verify'): p.verify_rehearsal(value,20261027,sha,2)

    def test_rehearsal_subprocess_uses_saved_report_and_rejects_fake_success(self):
        sha='a'*64
        with tempfile.TemporaryDirectory() as folder:
            root=Path(folder)
            result_dir=root/'detail_isolated_test'
            result_dir.mkdir()
            value=dict(status='TDX_DETAIL_CAPTURED_SAMPLE_ISOLATED_VERIFIED_NO_PRODUCTION_WRITES',production_writes=False,
                       scratch_removed=True,scratch_writes=True,report_directory=str(result_dir),
                       source_evidence=dict(day=20261027,plan_sha256=sha,candidate_files_verified=2,sample_units=[{},{}]),
                       publication_recovery_probe=dict(plan_sha256=sha,sample_units=2,resumed={'REUSED':1,'INSERTED':1},
                                                       replay={'REUSED':2},cross_account='CHENHAO_SQL_MULTISET_VERIFIED'),
                       checks={k:dict(source_multiset_verified=True,duplicates_preserved=True) for k in ('before_merge','after_merge')})
            (result_dir/'report.json').write_text(json.dumps(value),encoding='utf-8')
            def run(command,**kwargs):
                kwargs['stdout'].write(json.dumps(value)+'\n')
                return SimpleNamespace(returncode=0)
            with patch.object(p,'BASE',root),patch.object(p.subprocess,'run',side_effect=run):
                self.assertEqual(p.rehearse(dt.date(2026,10,27),root/'target',sha,2,root,'python'),result_dir.resolve())
                value['scratch_removed']=False
                with self.assertRaisesRegex(ValueError,'did not verify'):
                    p.rehearse(dt.date(2026,10,27),root/'target',sha,2,root,'python')

    def test_publication_receipt_requires_full_verified_scope(self):
        digest='a'*64
        result=dict(status='TDX_DETAIL_DAILY_RELEASE_PUBLISHED_AND_VERIFIED',day=20261027,plan_sha256=digest,
                    units=2,counts={'INSERTED':2},production_writes=True,
                    acceptance=dict(full_multiset_verified=True,units=2,cross_account='chenhao'),
                    sdk_sample=dict(source_multiset_verified=True,duplicates_preserved=True),
                    unselected_existing_preserved=True,previous_day_fingerprint_unchanged=True)
        p.verify_publication(result,20261027,digest,2)
        result['acceptance']['units']=1
        with self.assertRaisesRegex(ValueError,'did not verify'): p.verify_publication(result,20261027,digest,2)
        result['acceptance']['units']=2
        result['production_writes']=False
        with self.assertRaisesRegex(ValueError,'did not verify'): p.verify_publication(result,20261027,digest,2)
        result['production_writes']=True
        result['counts']={'INSERTED':3,'REUSED':-1}
        with self.assertRaisesRegex(ValueError,'did not verify'): p.verify_publication(result,20261027,digest,2)

    def test_publication_subprocess_requires_matching_persisted_report(self):
        digest='a'*64
        with tempfile.TemporaryDirectory() as folder:
            root=Path(folder)
            out=root/'pipeline'
            out.mkdir()
            report_dir=root/'detail_daily_quality_release'/'20261027'/'run_test'
            report_dir.mkdir(parents=True)
            value=dict(status='TDX_DETAIL_DAILY_RELEASE_PUBLISHED_AND_VERIFIED',day=20261027,plan_sha256=digest,
                       units=2,counts={'INSERTED':2},production_writes=True,report_directory=str(report_dir.resolve()),
                       acceptance=dict(full_multiset_verified=True,units=2,cross_account='chenhao'),
                       sdk_sample=dict(source_multiset_verified=True,duplicates_preserved=True),
                       unselected_existing_preserved=True,previous_day_fingerprint_unchanged=True)
            (report_dir/'report.json').write_text(json.dumps(value),encoding='utf-8')
            def run(command,**kwargs):
                self.assertIn('--execute',command)
                kwargs['stdout'].write(json.dumps(value)+'\n')
                return SimpleNamespace(returncode=0)
            with patch.object(p,'BASE',root.resolve()),patch.object(p.subprocess,'run',side_effect=run):
                actual=p.publish(dt.date(2026,10,27),root/'target',digest,root/'rehearsal',2,out,'python')
                self.assertEqual(actual,value)
                (report_dir/'report.json').write_text('{}',encoding='utf-8')
                with self.assertRaisesRegex(ValueError,'saved report differs'):
                    p.publish(dt.date(2026,10,27),root/'target',digest,root/'rehearsal',2,out,'python')

    def test_completed_dispatch_reuses_receipt_but_unresolved_is_blocked(self):
        digest='a'*64
        with tempfile.TemporaryDirectory() as folder:
            root=Path(folder).resolve()
            report_dir=root/'detail_daily_quality_release'/'20261027'/'run_test'
            report_dir.mkdir(parents=True)
            result=dict(status='TDX_DETAIL_DAILY_RELEASE_PUBLISHED_AND_VERIFIED',day=20261027,plan_sha256=digest,
                        units=2,counts={'INSERTED':2},production_writes=True,
                        acceptance=dict(full_multiset_verified=True,units=2,cross_account='chenhao'),
                        sdk_sample=dict(source_multiset_verified=True,duplicates_preserved=True),
                        unselected_existing_preserved=True,previous_day_fingerprint_unchanged=True)
            (report_dir/'report.json').write_bytes(p.canonical(result))
            marker=dict(status='PUBLISHED_AND_VERIFIED',day=20261027,publication_directory=str(report_dir),plan_sha256=digest)
            path=root/'dispatch.json'
            path.write_bytes(p.canonical(marker))
            with patch.object(p,'BASE',root):
                self.assertEqual(p.completed_dispatch(path,dt.date(2026,10,27)),marker)
                marker['status']='PUBLISH_DISPATCHED_REQUIRES_RECONCILIATION'
                path.write_bytes(p.canonical(marker))
                with self.assertRaisesRegex(ValueError,'unresolved'): p.completed_dispatch(path,dt.date(2026,10,27))

    def test_dispatch_marker_precedes_writes_and_remains_pending_after_failure(self):
        with tempfile.TemporaryDirectory() as d:
            root=Path(d)
            dispatch=root/'dispatch.json'
            report=dict(day=20261027,target_states={'EMPTY_CANDIDATE':2},candidate_units=2,
                        target_directory=str(root/'target'),target_plan_sha256='a'*64,rehearsal_directory=str(root/'rehearsal'))
            def fail(*args):
                self.assertEqual(p.read(dispatch)['status'],'PUBLISH_DISPATCHED_REQUIRES_RECONCILIATION')
                raise TimeoutError('unknown outcome')
            with patch.object(p,'publish',side_effect=fail):
                with self.assertRaises(TimeoutError): p.dispatch_publication(dt.date(2026,10,27),report,root,dispatch,'python')
            self.assertEqual(p.read(dispatch)['status'],'PUBLISH_DISPATCHED_REQUIRES_RECONCILIATION')
            with self.assertRaisesRegex(ValueError,'unresolved'): p.completed_dispatch(dispatch,dt.date(2026,10,27))

    def test_dispatch_rejects_mixed_existing_targets_before_writing(self):
        with tempfile.TemporaryDirectory() as d:
            root=Path(d)
            report=dict(day=20261027,target_states={'EMPTY_CANDIDATE':1,'EXACT_REUSABLE':1},candidate_units=2)
            with patch.object(p,'publish') as publisher:
                with self.assertRaisesRegex(ValueError,'not entirely empty'):
                    p.dispatch_publication(dt.date(2026,10,27),report,root,root/'dispatch.json','python')
                publisher.assert_not_called()
            self.assertFalse((root/'dispatch.json').exists())


if __name__=='__main__': unittest.main()
