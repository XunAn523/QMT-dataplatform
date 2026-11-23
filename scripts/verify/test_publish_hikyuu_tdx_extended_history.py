import copy
import datetime as dt
import gzip
import hashlib
import json
from pathlib import Path
import tempfile
import unittest
from contextlib import redirect_stdout
import io
from unittest.mock import Mock,patch
from zoneinfo import ZoneInfo

import publish_hikyuu_tdx_extended_history as task
from test_prepare_hikyuu_tdx_extended_stage import fixture
from hikyuu_daily_incremental import FIELDS,encode_rowbinary,epoch_from_stamp


def binary(stamp,price=1000):
    return encode_rowbinary(dict(zip(FIELDS,('SH','600001',epoch_from_stamp(stamp),price,price+1,
        price-1,price,10000,100000))),'DAY')


class PublisherTests(unittest.TestCase):
    def test_reconciliation_keeps_original_conflicts_and_handles_json_uint64_strings(self):
        with tempfile.TemporaryDirectory(dir=Path.cwd()) as directory:
            root = Path(directory)
            plan,batch,_,old,data = fixture(root)
            with patch.object(task.stage.additions,'read_live',return_value=[dict(code='600001',payloads=[list(map(str,old))])]):
                state,proof = task.reconcile(Mock(),root,plan,batch)
            self.assertEqual(state,'EMPTY')
            new = list(task.payloads(root/batch['file'],'DAY')[('SH','600001')].values())[0]
            original = copy.deepcopy(old)
            with patch.object(task.stage.additions,'read_live',return_value=[dict(code='600001',payloads=[list(old),list(new)])]):
                next_state,next_proof = task.reconcile(Mock(),root,plan,batch)
            self.assertEqual(next_state,'EXACT')
            self.assertEqual(proof,next_proof)
            self.assertEqual(old,original)

    def test_partial_duplicate_or_changed_formal_batch_is_never_accepted(self):
        with tempfile.TemporaryDirectory(dir=Path.cwd()) as directory:
            root=Path(directory)
            plan,batch,_,old,_ = fixture(root)
            data = binary(199201020000)+binary(199201030000)
            (root/batch['file']).write_bytes(data)
            batch.update(missing=2,bytes=len(data),sha256=hashlib.sha256(data).hexdigest())
            new = list(task.payloads(root/batch['file'],'DAY')[('SH','600001')].values())
            for rows in ([old,new[0]],[old,*new,new[0]],[*new]):
                with patch.object(task.stage.additions,'read_live',return_value=[dict(code='600001',payloads=rows)]):
                    with self.assertRaises(ValueError):
                        task.reconcile(Mock(),root,plan,batch)

    def test_append_sql_can_only_copy_exact_owned_native_stages(self):
        batch=dict(period='DAY',target_table='day_k',market='SH',identities=[dict(market='SH',code='600001')])
        query=task.append_sql(batch,'HIKYUU_SDK_FIXED_UTC8_HOLD_DST')
        self.assertTrue(query.startswith('INSERT INTO hku_data.day_k '))
        self.assertIn('FROM hku_data.tdx_extended_day_stage_20261022',query)
        self.assertIn('WHERE modulo(toUInt64(date)+28800,86400)=0',query)
        self.assertNotIn('UPDATE',query)
        self.assertNotIn('EXCHANGE',query)
        with self.assertRaises(ValueError):
            task.append_sql(dict(batch,target_table='factor_day'))

    def test_metadata_updates_only_reviewed_active_startdate(self):
        before=dict(market='SH',code='600001',name='test',type=1,valid=1,startDate=20240307,endDate=99999999)
        change=dict(before=before,proposed=dict(before,startDate=19910916))
        query=task.metadata_sql([change])
        self.assertIn('UPDATE startDate=',query)
        self.assertIn('WHERE valid=1 AND (market,code,startDate)',query)
        self.assertIn('SETTINGS mutations_sync=2',query)
        for bad in (dict(change,proposed=dict(change['proposed'],valid=0)),
                    dict(change,proposed=dict(before,startDate=20250307))):
            with self.assertRaises(ValueError):
                task.metadata_sql([bad])

    def test_sdk_codec_selects_evidence_based_policy_and_rejects_unknown_offsets(self):
        stamps=(199012190000,199106030000,199109160000,202610210000)
        with tempfile.TemporaryDirectory(dir=Path.cwd()) as directory:
            for timezone,expected in ((ZoneInfo('Asia/Shanghai'),'ZONEINFO'),
                    (dt.timezone(dt.timedelta(hours=8)),'HIKYUU_SDK_FIXED_UTC8_HOLD_DST')):
                values={str(s):int(dt.datetime.strptime(str(s),'%Y%m%d%H%M').replace(tzinfo=timezone).timestamp()) for s in stamps}
                completed=Mock(returncode=0,stdout='SDK info\nHKU_DATE_CODEC '+json.dumps(values)+'\n',stderr='')
                with patch.object(task.subprocess,'run',return_value=completed) as process:
                    self.assertEqual(task.client_timestamp_policy(Path(directory)),expected)
                    compile(process.call_args.args[0][-1],'datetime codec worker','exec')
            with patch.object(task.subprocess,'run',return_value=Mock(returncode=0,stdout='HKU_DATE_CODEC {}\n',stderr='')):
                with self.assertRaisesRegex(ValueError,'Unrecognized'):
                    task.client_timestamp_policy(Path(directory))

    def test_publication_plan_holds_incompatible_dates_and_derives_visibility_from_selected_day(self):
        with tempfile.TemporaryDirectory(dir=Path.cwd()) as directory:
            root=Path(directory)
            source,batch,_,old,_=fixture(root)
            before=dict(market='SH',code='600001',name='test',type=1,valid=1,startDate=20240307,endDate=99999999)
            proposal=dict(market='SH',code='600001',kind='EQUITY',before=before,proposed=dict(before,startDate=19910603))
            source['metadata_before']=[before]
            (root/batch['file']).write_bytes(binary(199106030000)+binary(199109160000))
            batch.update(missing=2,bytes=88,sha256=hashlib.sha256((root/batch['file']).read_bytes()).hexdigest())
            with gzip.open(root/'comparisons.jsonl.gz','wt',encoding='utf-8') as stream:
                stream.write(json.dumps(dict(period='DAY',market='SH',code='600001',live_first='2026-10-21'))+'\n')
            def rows(query,**_kwargs):
                return [before] if 'hku_base.stock' in query else [dict(market='SH',lastDate=20261021)]
            db=Mock(rows=Mock(side_effect=rows))
            with patch.object(task.stage,'CONTROL',root),patch.object(task.stage.additions,'read_live',
                    return_value=[dict(code='600001',payloads=[old])]),patch.object(task,'durable_json',
                    side_effect=lambda p,v:p.write_text(json.dumps(v),encoding='utf-8')):
                plan=task.prepare(db,root,source,[proposal],{},'HIKYUU_SDK_FIXED_UTC8_HOLD_DST')
                (root/'publication-plan.json').write_text(json.dumps(dict(plan,captured_through='2026-10-20')),encoding='utf-8')
                with self.assertRaisesRegex(ValueError,'Immutable'):
                    task.prepare(db,root,source,[proposal],{},'HIKYUU_SDK_FIXED_UTC8_HOLD_DST')
            self.assertEqual(plan['held_timestamp_rows'],1)
            self.assertEqual(plan['counts']['DAY']['EQUITY']['SH'],1)
            self.assertEqual(plan['metadata_proposals'][0]['proposed']['startDate'],19910916)
            self.assertEqual(plan['watermark'],[dict(market='SH',lastDate=20261021)])

    def test_publication_journals_before_insert_and_metadata_and_exact_replay_sends_nothing(self):
        with tempfile.TemporaryDirectory(dir=Path.cwd()) as directory:
            root=Path(directory)
            source,batch,_,old,_=fixture(root)
            before=dict(market='SH',code='600001',name='test',type=1,valid=1,startDate=20240307,endDate=99999999)
            proposal=dict(market='SH',code='600001',kind='EQUITY',before=before,proposed=dict(before,startDate=19920102))
            source['metadata_before']=[before]
            with gzip.open(root/'comparisons.jsonl.gz','wt',encoding='utf-8') as stream:
                stream.write(json.dumps(dict(period='DAY',market='SH',code='600001',live_first='2026-10-21'))+'\n')
            live,stock,events=[old],[dict(before)],[]
            def rows(query,**kwargs):
                if query.startswith('SELECT count() AS rows FROM hku_data.tdx_extended_'):
                    self.assertEqual(kwargs,dict(max_rows_to_read=50000000))
                    return [dict(rows=1 if 'tdx_extended_day_' in query else 0)]
                return copy.deepcopy(stock) if 'hku_base.stock' in query else [dict(market='SH',lastDate=20261021)]
            def execute(_db,sql,_query_id):
                journal=task.release.read(root/'publish-attempt.json')
                if sql.startswith('INSERT INTO hku_data.day_k '):
                    self.assertEqual(journal['batches'][batch['file']]['state'],'MAYBE')
                    events.append('INSERT')
                    live.extend(task.payloads(root/batch['file'],'DAY')[('SH','600001')].values())
                elif sql.startswith('ALTER TABLE hku_base.stock UPDATE startDate='):
                    self.assertEqual(journal['metadata']['0']['state'],'MAYBE')
                    events.append('DATE')
                    stock[0]['startDate']=19920102
                else:
                    self.fail('Unexpected write: '+sql)
            def runtime(*_args,**_kwargs):
                events.append('RUNTIME')
                return 60
            with patch.object(task.stage,'CONTROL',root),patch.object(task,'fixed_stage',return_value=(root,source,[proposal],{})), \
                    patch.object(task,'schema_and_pending'),patch.object(task,'client_timestamp_policy',return_value='ZONEINFO'), \
                    patch.object(task.stage,'stage_metadata',return_value={}), \
                    patch.object(task.stage.additions,'read_live',side_effect=lambda *_a,**_k:[dict(code='600001',payloads=list(live))]), \
                    patch.object(task,'execute',side_effect=execute),patch.object(task,'samples',return_value=([],{})), \
                    patch.object(task,'client_check',return_value=1),patch.object(task.release,'load_release',return_value={}), \
                    patch('hikyuu_daily_incremental.client_verify',side_effect=runtime), \
                    patch.object(task,'durable_json',side_effect=lambda p,v:p.write_text(json.dumps(v),encoding='utf-8')), \
                    redirect_stdout(io.StringIO()):
                output=root/'out1'
                output.mkdir()
                first=task.publish(Mock(rows=Mock(side_effect=rows)),output)
                output=root/'out2'
                output.mkdir()
                second=task.publish(Mock(rows=Mock(side_effect=rows)),output)
            self.assertEqual(events[:3],['RUNTIME','INSERT','DATE'])
            self.assertEqual(events.count('INSERT'),1)
            self.assertEqual(events.count('DATE'),1)
            self.assertEqual(first['inserted_batches'],1)
            self.assertEqual(second['inserted_batches'],0)
            self.assertEqual(len(live),2)
            self.assertEqual(tuple(live[0]),old)
            self.assertFalse(second['database_writes_this_run'])
            self.assertEqual(task.release.read(root/'publish-attempt.json')['status'],'PUBLISHED_PENDING_ACCEPTANCE')


if __name__=='__main__':
    unittest.main()
