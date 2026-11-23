import hashlib
import io
import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import Mock,patch

import hikyuu_extended_history as task
from hikyuu_daily_incremental import FIELDS,encode_rowbinary,epoch_from_stamp


def binary(stamp,code='600001',price=1000,name='DAY'):
    return encode_rowbinary(dict(zip(FIELDS,('SH',code,epoch_from_stamp(stamp),price,price+1,price-1,
                                             price,10000,100000))),name)


def save(path,value):
    path.write_text(json.dumps(value),encoding='utf-8')


class ExtendedTests(unittest.TestCase):
    def test_large_identity_batch_is_split_without_skipping_any_original(self):
        with tempfile.TemporaryDirectory(dir=Path.cwd()) as directory:
            root=Path(directory)
            (root/'empty').write_bytes(b'')
            proofs=[dict(market='SH',code=str(600000+i),live_rows=0,
                         live_before_sha256=hashlib.sha256(b'').hexdigest()) for i in range(17)]
            batch=dict(period='DAY',market='SH',file='empty',sha256=task.sha256_file(root/'empty'),identities=proofs)
            accepted=dict(plan=dict(timestamp_policy='ZONEINFO'),receipt=dict(candidate_rows=0),
                source=dict(captured_through='2026-10-21',batches=[batch]))
            db=Mock(rows=Mock(return_value=[]))
            progress=Mock()
            with patch.object(task,'PLAN_DIRECTORY',root):
                self.assertEqual(task.verify_targets(db,accepted,progress=progress)['rows'],0)
            self.assertEqual(db.rows.call_count,3)
            queries=[call.args[0] for call in db.rows.call_args_list]
            for proof in proofs:
                self.assertEqual(sum("'"+proof['code']+"'" in query for query in queries),1)
            self.assertEqual(progress.call_args.args[0]['batch'],1)

    def test_instrumented_stream_reader_used_for_extended_and_original_periods(self):
        from hikyuu_acceptance_transport import ReadOnlyAuditDB
        db=ReadOnlyAuditDB(dict(url='http://localhost:8123',usr='test',pwd='secret'))
        with patch.object(db,'rowbinary_digest',return_value={}) as digest:
            task.baseline_query(db,'SELECT x FROM hku_data.min_k','1MIN')
            digest.assert_called_once_with('SELECT x FROM hku_data.min_k')
        sql='SELECT '+','.join(task.FIELDS)+' FROM hku_data.day_k ORDER BY market,code,date'
        with patch.object(task,'load_release',return_value={}),patch.object(task,'added_dates',return_value={}), \
                patch.object(db,'rowbinary_digest',return_value={}) as digest:
            task.baseline_query(db,sql,'DAY')
            self.assertEqual(digest.call_args.kwargs['width'],44)
            self.assertEqual(digest.call_args.kwargs['transform'](binary(202403070000)),binary(202403070000))

    def tearDown(self):
        task.added_dates.cache_clear()

    def test_exact_key_exclusion_preserves_other_identities_values_and_old_duplicates(self):
        import numpy as np
        old = binary(202403070000)
        added = binary(199201020000)
        other = binary(199201020000,code='600002')
        index = {(b'SH',b'600001'):np.array([epoch_from_stamp(199201020000)],dtype='<u4')}
        self.assertEqual(task.remove_added(added+old+old+other,'DAY',index),old+old+other)

    def test_historical_dst_is_held_without_changing_any_source_byte(self):
        import numpy as np
        summer,winter = binary(199106030000),binary(199109160000)
        values = np.frombuffer(summer+winter,dtype=task.dtype('DAY'))
        self.assertEqual(task.eligible(values,'ZONEINFO').tolist(),[True,True])
        self.assertEqual(task.eligible(values,'HIKYUU_SDK_FIXED_UTC8_HOLD_DST').tolist(),[False,True])
        self.assertEqual(values.tobytes(),summer+winter)
        with tempfile.TemporaryDirectory(dir=Path.cwd()) as directory:
            path = Path(directory)/'candidate'
            path.write_bytes(summer+winter)
            result = task.candidate_payloads(path,'DAY','HIKYUU_SDK_FIXED_UTC8_HOLD_DST')
            self.assertEqual(list(result[('SH','600001')]),[epoch_from_stamp(199109160000)])
            self.assertEqual(path.read_bytes(),summer+winter)

    def test_compact_key_index_is_verified_and_filters_only_published_eligible_keys(self):
        with tempfile.TemporaryDirectory(dir=Path.cwd()) as directory:
            root = Path(directory)
            (root/'candidates').mkdir()
            path = root/'candidates/day.rowbinary'
            path.write_bytes(binary(199106030000)+binary(199109160000))
            batch = dict(period='DAY',file='candidates/day.rowbinary',bytes=88,missing=2,
                         sha256=task.sha256_file(path))
            accepted = dict(plan=dict(timestamp_policy='HIKYUU_SDK_FIXED_UTC8_HOLD_DST'),source=dict(batches=[batch]))
            with patch.object(task,'PLAN_DIRECTORY',root),patch.object(task,'load_release',return_value=accepted):
                self.assertEqual(task.added_dates('DAY')[(b'SH',b'600001')].tolist(),[epoch_from_stamp(199109160000)])
                task.added_dates.cache_clear()
                path.write_bytes(b'changed')
                with self.assertRaisesRegex(ValueError,'candidate changed'):
                    task.added_dates('DAY')

    def test_streamed_baseline_handles_partial_network_chunks_and_rejects_truncation(self):
        import numpy as np
        old,added = binary(202403070000),binary(199201020000)
        data = added+old+old
        class Chunked(io.BytesIO):
            def read(self,size=-1):
                return super().read(min(size,31))
        response = Chunked(data)
        opener = Mock(open=Mock(return_value=response))
        index = {(b'SH',b'600001'):np.array([epoch_from_stamp(199201020000)],dtype='<u4')}
        db = Mock(auth=dict(url='http://localhost:8123',usr='test',pwd='secret'))
        sql = 'SELECT '+','.join(FIELDS)+' FROM hku_data.day_k ORDER BY market,code,date'
        with patch.object(task,'load_release',return_value={}),patch.object(task,'added_dates',return_value=index), \
                patch.object(task.urllib.request,'build_opener',return_value=opener):
            result = task.baseline_query(db,sql,'DAY')
        self.assertEqual(result,dict(bytes=len(old)*2,sha256=hashlib.sha256(old+old).hexdigest()))
        with patch.object(task,'load_release',return_value={}),patch.object(task,'added_dates',return_value=index), \
                patch.object(task.urllib.request,'build_opener',return_value=Mock(open=Mock(return_value=io.BytesIO(data[:-1])))):
            with self.assertRaisesRegex(ValueError,'Incomplete RowBinary'):
                task.baseline_query(db,sql,'DAY')

    def test_missing_release_keeps_original_reader_and_full_audit_behavior(self):
        with patch.object(task,'load_release',return_value=None):
            reader = Mock(return_value=dict(bytes=44,sha256='original'))
            self.assertEqual(task.baseline_query(Mock(),'unmodified query','DAY',original=reader)['sha256'],'original')
            self.assertIsNone(task.verify_targets(Mock()))
            self.assertEqual(task.count('DAY'),0)

    def test_extension_counts_add_without_mutating_original_expectations(self):
        counts={name:{kind:{market:0 for market in ('BJ','SH','SZ')} for kind in ('EQUITY','INDEX','FUND')}
                for name in task.TABLES}
        counts['DAY']['EQUITY']['SH']=7
        counts['DAY']['INDEX']['SH']=3
        accepted=dict(plan=dict(counts=counts,first_day='1990-12-19'))
        expected={'hku_data.day_k':dict(BJ=1,SH=2,SZ=3),'hku_base.stock':dict(BJ=4,SH=5,SZ=6)}
        with patch.object(task,'load_release',return_value=accepted):
            result=task.apply_expectations(expected)
            self.assertEqual(result['hku_data.day_k']['SH'],12)
            self.assertEqual(expected['hku_data.day_k']['SH'],2)
            self.assertEqual(result['hku_base.stock'],expected['hku_base.stock'])
            self.assertEqual(task.first_dates()['hku_data.day_k'],'1990-12-19')

    def test_cross_account_first_dates_are_validated_without_reading_root_artifacts(self):
        from audit_cross_account_availability import BASE_EXPECTED,validate_snapshot,check_table
        first={table:'2024-03-07' for table in ('hku_data.day_k','hku_data.min_k','hku_data.min5_k')}
        first['hku_data.day_k']='1990-12-19'
        snapshot=dict(expected=BASE_EXPECTED,accepted_through='2026-10-21',first_dates=first)
        self.assertEqual(validate_snapshot(snapshot),snapshot)
        db=Mock(rows=Mock(return_value=[dict(market='SH',rows=1,first='1990-12-19 00:00:00',last='2026-10-21 00:00:00')]))
        self.assertEqual(check_table(db,'hku_data.day_k',{'SH':1},'2026-10-21',first=first['hku_data.day_k'])[0]['rows'],1)
        self.assertEqual(db.rows.call_args.kwargs,dict(max_rows_to_read=50000000))
        with self.assertRaises(ValueError):
            validate_snapshot(dict(snapshot,first_dates=dict(first,**{'hku_data.min_k':'1989-12-19'})))

    def test_acceptance_manifest_rejects_changed_counts_hashes_and_held_evidence(self):
        with tempfile.TemporaryDirectory(dir=Path.cwd()) as directory:
            root=Path(directory)
            source_dir=root/'source'
            source_dir.mkdir()
            save(source_dir/'plan.json',dict(batches=[dict(missing=21903777)]))
            pinned=task.sha256_file(source_dir/'plan.json')
            (root/'held-timestamps.jsonl.gz').write_bytes(b'held evidence')
            counts={name:{kind:{market:0 for market in ('BJ','SH','SZ')} for kind in ('EQUITY','INDEX','FUND')}
                    for name in task.TABLES}
            counts['DAY']['EQUITY']['SH']=21903776
            plan=dict(source_plan_sha256=pinned,counts=counts,metadata_proposals=[],timestamp_policy='HIKYUU_SDK_FIXED_UTC8_HOLD_DST',
                      held_timestamps_sha256=task.sha256_file(root/'held-timestamps.jsonl.gz'))
            save(root/'publication-plan.json',plan)
            report=dict(status=task.SUCCESS,source_plan_sha256=pinned,
                publication_plan_sha256=task.sha256_file(root/'publication-plan.json'),existing_values_preserved=True,
                market_watermark_unchanged=True,formal_schema_uuids_unchanged=True,client_sample_rows=1,
                candidate_rows=21903776,held_timestamp_rows=1,metadata_updated=0,counts=counts)
            save(root/'publish.json',report)
            with patch.object(task,'ROOT',root),patch.object(task,'PLAN_DIRECTORY',source_dir),patch.object(task,'PLAN_SHA256',pinned):
                self.assertEqual(task.load_release()['receipt']['candidate_rows'],21903776)
                save(root/'publish.json',dict(report,candidate_rows=21903775))
                with self.assertRaises(ValueError):
                    task.load_release()
                save(root/'publish.json',report)
                (root/'held-timestamps.jsonl.gz').write_bytes(b'tampered')
                with self.assertRaisesRegex(ValueError,'Held timestamp'):
                    task.load_release()

    def test_unresolved_publication_blocks_daily_but_its_own_reconciliation_is_allowed(self):
        with tempfile.TemporaryDirectory(dir=Path.cwd()) as directory:
            root = Path(directory)
            save(root/'publish-attempt.json',dict(status='MAYBE'))
            with patch.object(task,'ROOT',root):
                with self.assertRaisesRegex(ValueError,'unresolved'):
                    task.assert_resolved()
                task.assert_resolved(task.PLAN_SHA256)
                save(root/'publish-attempt.json',dict(status='COMPLETE'))
                with patch.object(task,'load_release',return_value=None):
                    with self.assertRaises(ValueError):
                        task.assert_resolved()

    def test_extended_audit_detects_missing_added_values_changed_originals_and_duplicates(self):
        old,new = binary(202403070000),binary(199201020000)
        import struct
        decode = lambda data:struct.unpack('<2s6sIIIIIQQ',data)[2:]
        original,added = decode(old),decode(new)
        with tempfile.TemporaryDirectory(dir=Path.cwd()) as directory:
            root = Path(directory)
            path = root/'new.rowbinary'
            path.write_bytes(new)
            batch = dict(period='DAY',file=path.name,market='SH',sha256=task.sha256_file(path),
                identities=[dict(market='SH',code='600001',live_rows=1,live_before_sha256=hashlib.sha256(old).hexdigest())])
            accepted = dict(plan=dict(timestamp_policy='ZONEINFO'),receipt=dict(candidate_rows=1),
                source=dict(captured_through='2026-10-21',batches=[batch]))
            db = Mock(rows=Mock(return_value=[dict(code='600001',payloads=[[str(x) for x in original],list(added)])]))
            with patch.object(task,'PLAN_DIRECTORY',root):
                self.assertEqual(task.verify_targets(db,accepted)['rows'],1)
                for rows in ([original],[original,added,added],[added]):
                    db.rows.return_value=[dict(code='600001',payloads=rows)]
                    with self.assertRaises(ValueError):
                        task.verify_targets(db,accepted)


if __name__=='__main__':
    unittest.main()
