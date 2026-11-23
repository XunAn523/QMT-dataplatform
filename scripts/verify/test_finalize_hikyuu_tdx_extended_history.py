import json
from pathlib import Path
import tempfile
import unittest
from contextlib import redirect_stdout
import io
from unittest.mock import Mock,patch

import finalize_hikyuu_tdx_extended_history as task


class AcceptanceTests(unittest.TestCase):
    def test_readonly_resume_never_calls_publisher_and_failure_keeps_pending(self):
        with tempfile.TemporaryDirectory(dir=Path.cwd()) as directory:
            root=Path(directory)
            marker=root/'publish-attempt.json'
            marker.write_text(json.dumps(dict(status='PUBLISHED_PENDING_ACCEPTANCE')))
            published=dict(database_writes_this_run=False)
            save=lambda p,v:p.write_text(json.dumps(v),encoding='utf-8')
            with patch.object(task.publish.stage,'CONTROL',root),patch.object(task.publish,'publish') as publisher, \
                    patch.object(task,'resume_receipt',return_value=published),patch.object(task,'assert_resolved'), \
                    patch.object(task,'verify_extension',side_effect=ValueError('read timeout')), \
                    patch.object(task,'durable_json',side_effect=save),redirect_stdout(io.StringIO()):
                with self.assertRaisesRegex(ValueError,'read timeout'):
                    task.run(Mock(),root,resume_acceptance=True)
            publisher.assert_not_called()
            self.assertEqual(json.loads(marker.read_text())['status'],'PUBLISHED_PENDING_ACCEPTANCE')
            self.assertEqual(json.loads((root/'progress.json').read_text())['phase'],'AUDITING_EXTENDED_AND_ORIGINAL_KLINES')

    def test_resume_requires_complete_exact_journal_and_unchanged_metadata(self):
        accepted=dict(receipt=dict(database_writes_this_run=True),
            source=dict(batches=[dict(file='candidate')]),
            plan=dict(metadata_proposals=[{}],other_metadata=[],watermark=[]))
        journal=dict(status='PUBLISHED_PENDING_ACCEPTANCE',plan_sha256='HASH',
                     batches=dict(candidate=dict(state='EXACT')),metadata={'0':dict(state='EXACT')})
        db=Mock(rows=Mock(return_value=[]))
        with patch.object(task.publish.release,'load_release',return_value=accepted), \
                patch.object(task.publish.release,'read',return_value=journal), \
                patch.object(task.publish,'sha256_file',return_value='HASH'), \
                patch.object(task.publish,'schema_and_pending') as schema, \
                patch.object(task.publish,'metadata',return_value=({}, {}, {})):
            self.assertFalse(task.resume_receipt(db)['database_writes_this_run'])
            schema.assert_called_once()
            for key,value in [('status','MAYBE'),('plan_sha256','OTHER'),('batches',{}),('metadata',{}),
                              ('batches',dict(candidate=dict(state='MAYBE')))]:
                with patch.object(task.publish.release,'read',return_value=dict(journal,**{key:value})):
                    with self.assertRaisesRegex(ValueError,'unfinished publication'):
                        task.resume_receipt(db)
            db.rows.return_value=[dict(market='SH',lastDate=20261022)]
            with self.assertRaisesRegex(ValueError,'watermark changed'):
                task.resume_receipt(db)

    def test_cross_account_read_uses_stdin_and_no_nested_sudo_or_credential_file(self):
        snapshot=dict(expected={},accepted_through='2026-10-21',first_dates={})
        completed=Mock(returncode=0,stdout=json.dumps(dict(status='CROSS_ACCOUNT_FULL_TABLE_READ_VERIFIED',login='chenhao',table_rows={})),stderr='')
        db=Mock(auth=dict(url='http://localhost:8123',usr='test',pwd='SECRET'))
        with tempfile.TemporaryDirectory(dir=Path.cwd()) as directory:
            root=Path(directory)
            with patch.object(task,'accepted_snapshot',return_value=snapshot), \
                    patch.object(task,'validate_snapshot',side_effect=lambda value:value), \
                    patch.object(task.subprocess,'run',return_value=completed) as process, \
                    patch.object(task,'durable_json'):
                self.assertEqual(task.account_read(db,root)['login'],'chenhao')
            args=process.call_args.args[0]
            self.assertEqual(args[:5],['sudo','-n','-H','-u','chenhao'])
            self.assertNotIn('SECRET',' '.join(args))
            self.assertEqual(json.loads(process.call_args.kwargs['input'])['auth']['pwd'],'SECRET')
            self.assertNotIn('sudo',task.ACCOUNT_WORKER)
            compile(task.ACCOUNT_WORKER,'account worker','exec')

    def test_cross_account_failure_log_redacts_credentials(self):
        db=Mock(auth=dict(url='http://localhost:8123',usr='test',pwd='SECRET'))
        with tempfile.TemporaryDirectory(dir=Path.cwd()) as directory:
            root=Path(directory)
            with patch.object(task,'accepted_snapshot',return_value={}), \
                    patch.object(task,'validate_snapshot',return_value={}), \
                    patch.object(task.subprocess,'run',return_value=Mock(returncode=1,stdout='',stderr='SECRET error')):
                with self.assertRaises(ValueError):
                    task.account_read(db,root)
            self.assertNotIn('SECRET',(root/'cross-account.log').read_text())

    def test_acceptance_marker_closes_only_after_all_payload_and_account_checks(self):
        for fail,resume in ((False,False),(True,False),(False,True),(True,True)):
            with self.subTest(fail=fail,resume=resume),tempfile.TemporaryDirectory(dir=Path.cwd()) as directory:
                root=Path(directory)
                output=root/'acceptance_run_test'
                output.mkdir()
                marker=root/'publish-attempt.json'
                marker.write_text(json.dumps(dict(status='PUBLISHED_PENDING_ACCEPTANCE')),encoding='utf-8')
                published=dict(database_writes_this_run=not resume,captured_through='2026-10-21',candidate_rows=10,
                    held_timestamp_rows=1,metadata_updated=1,client_sample_rows=1)
                save=lambda p,v:p.write_text(json.dumps(v),encoding='utf-8')
                with patch.object(task.publish.stage,'CONTROL',root),patch.object(task.publish,'publish',return_value=published) as publisher, \
                        patch.object(task,'resume_receipt',return_value=published) as receipt, \
                        patch.object(task,'assert_resolved'),patch.object(task,'verify_extension',
                            side_effect=ValueError('changed') if fail else None,return_value={}), \
                        patch.object(task,'accepted_expectations',return_value=({},dict(totals={}))), \
                        patch.object(task,'verify_daily_targets',return_value=dict(through='2026-10-21')), \
                        patch('replace_index_klines_with_tdx.replacement_receipt',return_value={}), \
                        patch.object(task.baseline,'source_identity',return_value=([],task.baseline.EXPECTED_IDENTITY_SHA256)), \
                        patch.object(task.baseline,'audit_tdx_only_indices',return_value={'DAY':dict(rows=1)}), \
                        patch.object(task,'load_fund_release',return_value={}),patch.object(task,'verify_fund_targets',return_value={}), \
                        patch.object(task,'account_read',return_value=dict(status='CROSS_ACCOUNT_FULL_TABLE_READ_VERIFIED',table_rows={})), \
                        patch.object(task.baseline,'audit_stock_receipts',return_value={}),patch.object(task,'durable_json',side_effect=save), \
                        redirect_stdout(io.StringIO()):
                    if fail:
                        with self.assertRaises(ValueError):
                            task.run(Mock(),output,resume_acceptance=resume)
                    else:
                        result=task.run(Mock(),output,resume_acceptance=resume)
                        self.assertIn('PUBLISHED_AND_ACCEPTED',result['status'])
                        self.assertEqual(result['production_writes'],not resume)
                        self.assertEqual(result['database_writes_this_run'],not resume)
                if resume:
                    publisher.assert_not_called()
                    receipt.assert_called_once()
                journal=json.loads(marker.read_text())
                self.assertEqual(journal['status'],'PUBLISHED_PENDING_ACCEPTANCE' if fail else 'COMPLETE')
                if not fail:
                    self.assertEqual(journal['acceptance_sha256'],task.publish.sha256_file(output/'report.json'))


if __name__=='__main__':
    unittest.main()
