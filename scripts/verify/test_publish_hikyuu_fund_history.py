"""Publication exercises real journals, SQL scopes and interruption recovery."""
from contextlib import ExitStack,redirect_stdout
import copy
import datetime as dt
import io
import json
from pathlib import Path
import re
import struct
import tempfile
from types import SimpleNamespace
import unittest
from unittest import mock

import publish_hikyuu_fund_history as target
import hikyuu_fund_release as release


def save(path,value):
    Path(path).write_text(json.dumps(value,ensure_ascii=False),encoding='utf-8')


def publish_run(db,root):
    # main() allocates a fresh per-run client/log directory on every replay.
    return target.publish(db,Path(tempfile.mkdtemp(prefix='run_',dir=root)))


def payload(period,market,code,stamp):
    row=dict(zip(target.FIELDS,(market,code,target.stage.capture.epoch_from_stamp(stamp),3125,3126,3124,3125,10000,200000)))
    return target.stage.capture.encode_rowbinary(row,period)


class Database:
    def __init__(self,plan):
        self.auth=dict(url='http://127.0.0.1:8123',usr='test',pwd='secret')
        self.host='127.0.0.1'
        self.stock={(row['market'],row['code']):dict(row) for row in plan['metadata_before']}
        self.stock[('SH','600000')]=dict(market='SH',code='600000',name='stock',type=1,valid=1,startDate=19991110,endDate=99999999)
        self.data={}
        self.writes=[]
        self.lost_insert=False
        self.lost_dates=False
        self.tamper=False
        for item in plan['periods']:
            stamp=202610200000 if item['name']=='DAY' else 202610201300
            original=payload(item['name'],'SH','600000',stamp)
            self.data[item['target_table']]=[('SH','600000',stamp,original)]

    def rows(self,sql):
        if 'FROM hku_base.stock' in sql:
            rows=[self.stock[key] for key in sorted(self.stock)]
            keys=re.findall(r"\('([A-Z]+)','([0-9]+)'\)",sql)
            return [row for row in rows if not keys or (row['market'],row['code']) in keys]
        if 'FROM hku_base.market' in sql:
            return [dict(market=market,lastDate=20261021) for market in ('BJ','SH','SZ')]
        raise AssertionError(sql)

    def rowbinary(self,db,sql):
        table=re.search(r'FROM hku_data\.([a-z0-9_]+)',sql)[1]
        keys=set(re.findall(r"\('([A-Z]+)','([0-9]+)'\)",sql))
        data=b''.join(row[3] for row in sorted(self.data[table]) if row[:2] in keys)
        return dict(bytes=len(data),sha256=target.stage.sha256(data))

    def counts(self,db,sql):
        table=re.search(r'FROM hku_data\.([a-z0-9_]+)',sql)[1]
        keys=set(re.findall(r"\('([A-Z]+)','([0-9]+)'\)",sql))
        if 'NOT IN' not in sql:
            return [dict(rows=sum(row[:2] in keys for row in self.data[table]))]
        rows=[row for row in self.data[table] if row[:2] not in keys]
        return [dict(market='SH',rows=len(rows),city_sum=target.stage.sha256(b''.join(row[3] for row in rows)),sip_sum='independent')]

    def execute(self,db,sql,query_id):
        self.writes.append(sql)
        if sql.startswith('INSERT INTO hku_base.stock '):
            row=json.loads(sql.split('FORMAT JSONEachRow\n')[1])
            self.stock[(row['market'],row['code'])]=row
        elif sql.startswith('ALTER TABLE hku_base.stock UPDATE startDate='):
            for market,code,date in re.findall(r"market='([A-Z]+)' AND code='([0-9]+)',toInt32\(([0-9]+)\)",sql):
                self.stock[(market,code)]['startDate']=int(date)
            if self.lost_dates:
                self.lost_dates=False
                raise OSError('lost date response')
        elif sql.startswith('INSERT INTO hku_data.'):
            table=re.search(r'INSERT INTO hku_data\.([a-z0-9_]+)',sql)[1]
            source=re.search(r'FROM hku_data\.([a-z0-9_]+)',sql)[1]
            keys=set(re.findall(r"\('([A-Z]+)','([0-9]+)'\)",sql))
            self.data[table].extend(row for row in self.data[source] if row[:2] in keys)
            if self.tamper:
                old=self.data[table][0]
                self.data[table][0]=(*old[:3],old[3][:-1]+b'x')
            if self.lost_insert:
                self.lost_insert=False
                raise OSError('lost kline response')
        else:
            raise AssertionError('Unauthorized SQL: '+sql)


def fixture(root):
    ids=[dict(market='SH',code='501001',classified_type=4),dict(market='SH',code='526090',classified_type=5),
         dict(market='SZ',code='159915',classified_type=5)]
    before=[dict(market=row['market'],code=row['code'],name='fund',type=row['classified_type'],valid=1,
                 startDate=20261015,endDate=99999999) for row in ids if row['code']!='526090']
    addition=dict(market='SH',code='526090',name='new',type=5,valid=1,startDate=20261016,endDate=99999999)
    changes=[dict(market='SH',code='501001',current_startDate=20261015,proposed_startDate=20240307)]
    after={(row['market'],row['code']):dict(row) for row in before}
    after[('SH','501001')]['startDate']=20240307
    after[('SH','526090')]=addition
    (root/'batches').mkdir()
    items=[]
    for name in ('DAY','1MIN'):
        period=next(row for row in target.stage.period_registry() if row['name']==name)
        batches=[]
        market_digests={}
        for market in ('BJ','SH','SZ'):
            selected=[row for row in ids if row['market']==market]
            data=b''
            for row in selected:
                stamp=202403070000 if name=='DAY' else 202610201300
                if row['code']=='526090' and name=='DAY':
                    stamp=202610160000
                data+=payload(name,market,row['code'],stamp)
            digest=dict(rows=len(selected),bytes=len(data),sha256=target.stage.sha256(data))
            market_digests[market]=digest
            if selected:
                filename='batches/'+name.lower()+'-'+market+'.rowbinary'
                (root/filename).write_bytes(data)
                batches.append(dict(file=filename,market=market,identities=[dict(market=row['market'],code=row['code']) for row in selected],**digest))
        items.append(dict(name=name,target_table=period['target_table'],stage_table=target.stage.STAGES[name],
                          batches=batches,market_rowbinary=market_digests))
    plan=dict(identities=ids,held_metadata=[dict(market=m,code=c) for m,c in sorted(target.HELD)],
              metadata_candidates=[addition],metadata_date_adjustments=changes,metadata_before=before,
              metadata_after=[after[key] for key in sorted(after)],periods=items,completed_through='2026-10-20')
    imported=dict(identities=ids+plan['held_metadata'],periods=items,schema={'tables':[]})
    built=dict(stage_uuids={row['stage_table']:'stage-uuid' for row in items})
    db=Database(plan)
    for item in items:
        table=item['stage_table']
        db.data[table]=[]
        fmt='<2s6sIIIIIQQ' if item['name']=='DAY' else '<B2sB6sIIIIIQQ'
        width=struct.calcsize(fmt)
        for batch in item['batches']:
            data=(root/batch['file']).read_bytes()
            for offset in range(0,len(data),width):
                value=struct.unpack(fmt,data[offset:offset+width])
                market,code,date=value[:3] if item['name']=='DAY' else (value[1],value[3],value[4])
                db.data[table].append((market.decode(),code.decode(),date,data[offset:offset+width]))
    return plan,imported,built,db


class PublisherTests(unittest.TestCase):
    def mocks(self,root,plan,imported,built,db):
        stack=ExitStack()
        patches={'ROOT':root,'fixed_inputs':mock.Mock(return_value=(imported,built)),
                 'prepare':mock.Mock(return_value=(plan,dict(publication_plan_sha256='publication'))),
                 'validate_plan':mock.Mock(),'validate_publication':mock.Mock(),
                 'execute':db.execute,'rowbinary_query':db.rowbinary,
                 'core_client_verify':mock.Mock(return_value=60),'client_check':mock.Mock(return_value=48)}
        for name,value in patches.items():
            stack.enter_context(mock.patch.object(target,name,value))
        stack.enter_context(mock.patch.object(release,'ROOT',root))
        stack.enter_context(mock.patch.object(target.stage,'read_rows',side_effect=db.counts))
        stack.enter_context(mock.patch.object(target.stage,'schema_contract',return_value=imported['schema']))
        stack.enter_context(mock.patch.object(target.stage.capture,'durable_json',side_effect=save))
        stack.enter_context(redirect_stdout(io.StringIO()))
        return stack

    def test_whole_publication_preserves_other_symbols_and_watermark(self):
        with tempfile.TemporaryDirectory(dir=Path.cwd()) as directory:
            root=Path(directory)
            plan,imported,built,db=fixture(root)
            initial_other=copy.deepcopy(db.stock[('SH','600000')])
            with self.mocks(root,plan,imported,built,db):
                result=publish_run(db,root)
            self.assertEqual(result['status'],target.SUCCESS)
            self.assertTrue(result['protected_fingerprints_unchanged'])
            self.assertEqual(db.stock[('SH','600000')],initial_other)
            self.assertEqual(db.stock[('SH','501001')]['startDate'],20240307)
            self.assertEqual(db.stock[('SH','526090')]['name'],'new')
            for sql in db.writes:
                self.assertNotIn('DROP ',sql)
                self.assertNotIn('EXCHANGE ',sql)
                self.assertNotIn('hku_base.market',sql)
                self.assertNotIn('factor_',sql)
            self.assertTrue((root/'publish.json').is_file())

    def test_lost_kline_response_is_reused_not_reinserted(self):
        with tempfile.TemporaryDirectory(dir=Path.cwd()) as directory:
            root=Path(directory)
            plan,imported,built,db=fixture(root)
            db.lost_insert=True
            with self.mocks(root,plan,imported,built,db):
                with self.assertRaisesRegex(OSError,'lost kline'):
                    publish_run(db,root)
                self.assertFalse((root/'publish.json').exists())
                result=publish_run(db,root)
            self.assertEqual(result['reused_batches'],1)
            self.assertEqual(len([sql for sql in db.writes if sql.startswith('INSERT INTO hku_data.')]),4)
            attempt=target.stage.capture.read_json(root/'publish-attempt.json')
            self.assertTrue(all(row['state']=='EXACT' for row in attempt['batches'].values()))

    def test_lost_metadata_mutation_response_is_exactly_reconciled(self):
        with tempfile.TemporaryDirectory(dir=Path.cwd()) as directory:
            root=Path(directory)
            plan,imported,built,db=fixture(root)
            db.lost_dates=True
            with self.mocks(root,plan,imported,built,db):
                with self.assertRaisesRegex(OSError,'lost date'):
                    publish_run(db,root)
                publish_run(db,root)
            self.assertEqual(sum(sql.startswith('ALTER ') for sql in db.writes),1)
            self.assertEqual(sum(sql.startswith('INSERT INTO hku_base.stock ') for sql in db.writes),1)

    def test_client_preflight_failure_makes_no_database_write(self):
        with tempfile.TemporaryDirectory(dir=Path.cwd()) as directory:
            root=Path(directory)
            plan,imported,built,db=fixture(root)
            with self.mocks(root,plan,imported,built,db),mock.patch.object(
                    target,'core_client_verify',side_effect=RuntimeError('license')):
                with self.assertRaisesRegex(RuntimeError,'license'):
                    publish_run(db,root)
            self.assertEqual(db.writes,[])

    def test_unknown_formal_rows_and_other_metadata_changes_stop_before_writes(self):
        with tempfile.TemporaryDirectory(dir=Path.cwd()) as directory:
            root=Path(directory)
            plan,imported,built,db=fixture(root)
            db.data['day_k'].append(db.data[target.stage.STAGES['DAY']][0])
            with self.mocks(root,plan,imported,built,db),self.assertRaisesRegex(ValueError,'appeared outside'):
                publish_run(db,root)
            self.assertEqual(db.writes,[])

    def test_protected_payload_drift_is_detected_and_not_accepted(self):
        with tempfile.TemporaryDirectory(dir=Path.cwd()) as directory:
            root=Path(directory)
            plan,imported,built,db=fixture(root)
            db.tamper=True
            with self.mocks(root,plan,imported,built,db),self.assertRaisesRegex(ValueError,'Protected stock/index'):
                publish_run(db,root)
            self.assertFalse((root/'publish.json').exists())

    def test_formal_insert_constructor_is_limited_to_approved_fund_ids(self):
        with tempfile.TemporaryDirectory(dir=Path.cwd()) as directory:
            plan,_,_,_=fixture(Path(directory))
            item=plan['periods'][0]
            batch=item['batches'][0]
            sql=target.append_sql(item,batch,plan['identities'])
            self.assertIn('INSERT INTO hku_data.day_k',sql)
            self.assertIn('WHERE (market,code) IN',sql)
            self.assertNotIn('GROUP BY',sql)
            changed=copy.deepcopy(batch)
            changed['identities']=[dict(market='SH',code='600000')]
            with self.assertRaises(ValueError):
                target.append_sql(item,changed,plan['identities'])
            changed['identities']=[dict(market='SZ',code='159047')]
            with self.assertRaises(ValueError):
                target.append_sql(item,changed,plan['identities'])

    def test_date_mutation_is_conditional_synchronous_and_changes_only_start_date(self):
        changes=[dict(market='SH',code='501001',current_startDate=20261015,proposed_startDate=20240307)]
        sql=target.date_update_sql(changes)
        self.assertTrue(sql.startswith('ALTER TABLE hku_base.stock UPDATE startDate='))
        self.assertIn('WHERE type IN (4,5)',sql)
        self.assertIn("('SH','501001',20261015)",sql)
        self.assertIn('mutations_sync=2',sql)
        changes[0]['proposed_startDate']=20261016
        with self.assertRaises(ValueError):
            target.date_update_sql(changes)

    def test_held_bytes_are_removed_without_changing_any_remaining_source_value(self):
        with tempfile.TemporaryDirectory(dir=Path.cwd()) as directory:
            root=Path(directory)
            (root/'batches').mkdir()
            (root/'publish-batches').mkdir()
            good=payload('DAY','SZ','159001',202610200000)
            held=payload('DAY','SZ','159047',202610200000)
            (root/'batches/source.rowbinary').write_bytes(good+held)
            item=dict(name='DAY',target_table='day_k',stage_table=target.stage.STAGES['DAY'],batches=[dict(
                market='SZ',file='batches/source.rowbinary',identities=[dict(market='SZ',code='159001'),dict(market='SZ',code='159047')])])
            with mock.patch.object(release,'ROOT',root):
                filtered=target.choose_publish_batches(item)
            path=root/filtered['batches'][0]['file']
            self.assertEqual(path.read_bytes(),good)
            self.assertEqual(filtered['market_rowbinary']['SZ']['rows'],1)


if __name__=='__main__':
    unittest.main()
