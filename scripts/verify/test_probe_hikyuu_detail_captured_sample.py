import unittest
import gzip
import tempfile
from pathlib import Path
from unittest.mock import patch
from probe_hikyuu_detail_captured_sample import (exact_uint,stamp,timeline_clocks,
                                                convert,compare,prepare,SAMPLES,DAY)
from review_hikyuu_detail_mapping import canonical,sha


class CapturedChecks(unittest.TestCase):
    def test_preparation_checks_saved_payload_and_request_hashes(self):
        scope=[dict(market=i[:2],code=i[2:],type=1,kind='EQUITY') for i in SAMPLES]
        plan=dict(day=DAY,scope=scope)
        plan_hash=sha(canonical(plan))
        with tempfile.TemporaryDirectory() as directory:
            root=Path(directory)
            (root/'plan.json').write_bytes(canonical(plan))
            (root/'report.json').write_bytes(canonical(dict(plan_sha256=plan_hash,
                status='TDX_DETAIL_MARKET_DAY_STUDIED_NO_WRITES',errors=[],completed_jobs=9,planned_jobs=9)))
            for identity in SAMPLES:
                folder=root/identity/str(DAY)
                folder.mkdir(parents=True)
                rows=[dict(time='10:00',price=1.23,vol=0,buyorsell=8)]
                payload=dict(TIMELINE=[],TRANSACTION=rows,DAY_reference=[])
                market={'SH':1,'SZ':0,'BJ':2}[identity[:2]]
                events=[dict(method='get_history_transaction_data',
                    args=[market,identity[2:],offset,2000,DAY],rows=value)
                    for offset,value in [(0,rows),(2000,[])]]
                files={'payload.json.gz':gzip.compress(canonical(payload)),
                       'requests.jsonl.gz':gzip.compress(b'\n'.join(map(canonical,events)))}
                for name,raw in files.items(): (folder/name).write_bytes(raw)
                receipt=dict(plan_sha256=plan_hash,identity=identity,day=DAY,kind='EQUITY',
                    day_reference=[],files={name:sha(raw) for name,raw in files.items()},
                    datasets={key:dict(shape=dict(rows=len(value)),flags=[],
                        status='EMPTY_END_OBSERVED' if key=='TRANSACTION' else 'EMPTY')
                        for key,value in payload.items() if key!='DAY_reference'})
                (folder/'receipt.json').write_bytes(canonical(receipt))
            with patch('probe_hikyuu_detail_captured_sample.PLAN_SHA',plan_hash):
                case=prepare(root)
                self.assertEqual(len(case['expected']['transdata']),9)
                self.assertEqual(len(case['source_order']),9)
                damaged=root/SAMPLES[0]/str(DAY)/'requests.jsonl.gz'
                damaged.write_bytes(damaged.read_bytes()+b'changed')
                with self.assertRaisesRegex(ValueError,'Saved source changed'): prepare(root)
            with self.assertRaisesRegex(ValueError,'pinned'): prepare(root)

    def test_integer_storage_without_float_truncation(self):
        self.assertEqual(exact_uint(11.44,1000),11440)
        self.assertEqual(exact_uint(0),0)
        for value in (0.1,-1,float('nan'),float('inf'),2**32,True,'1'):
            with self.assertRaises(ValueError): exact_uint(value)

    def test_timeline_convention_is_explicit_and_partial_rejected(self):
        clocks=timeline_clocks(240)
        self.assertEqual([clocks[i] for i in (0,119,120,239)],['09:30','11:29','13:00','14:59'])
        self.assertEqual(timeline_clocks(0),[])
        with self.assertRaises(ValueError): timeline_clocks(239)

    def test_source_minute_timezone_and_no_fake_seconds(self):
        self.assertEqual(stamp('10:00'),1792720800)
        with self.assertRaises(ValueError): stamp('10:00:03')

    def test_same_minute_duplicates_zero_and_unknown_direction_preserved(self):
        rows=[dict(time='10:00',price=11.44,vol=0,buyorsell=8)]*22
        expected,client,order=convert('SH510300',5,dict(TIMELINE=[]),rows)
        self.assertEqual(len(expected['transdata']),22)
        self.assertEqual(len({r['date'] for r in expected['transdata']}),1)
        self.assertEqual(client[0]['price'],1.144)
        self.assertEqual([r['source_position'] for r in order],list(range(22)))
        self.assertEqual(compare(client,list(reversed(client)))['client_rows'],44)
        with self.assertRaises(ValueError): compare(client,client[:-1])

    def test_price_scaling_not_applied_to_stock_or_index(self):
        for stock_type in (1,2,11):
            _,client,_=convert('SH000001',stock_type,dict(TIMELINE=[]),
                [dict(time='15:00',price=11.44,vol=3,buyorsell=2)])
            self.assertEqual(client[0]['price'],11.44)

    def test_no_source_record_mutation(self):
        raw=dict(price=12.27,vol=0)
        payload=dict(TIMELINE=[raw.copy() for _ in range(240)])
        expected,_,order=convert('SH512390',5,payload,[])
        self.assertEqual(len(expected['timeline']),240)
        self.assertEqual(payload['TIMELINE'][0],raw)
        self.assertEqual(order[0]['time_origin'],'SDK_POSITIONAL_CONVENTION')


if __name__=='__main__':
    unittest.main()
