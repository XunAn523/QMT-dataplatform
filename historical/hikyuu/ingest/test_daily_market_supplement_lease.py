import json
import unittest

from historical.hikyuu.ingest.daily_market_supplement_lease import decode


class SupplementLeaseTests(unittest.TestCase):
    def test_scoped_lease_validates_requested_and_fresh_symbols(self):
        value=dict(schema='terminal-daily-supplement-lease-v1',index_key='a'*64,
                   plan_sha256='b'*64,run_id='c'*32,expires_at=1120,
                   symbols=['688827.SH','920085.BJ'],fresh_symbols=['920085.BJ'])
        self.assertEqual(decode(json.dumps(value).encode(),'a'*64,'b'*64,1000),value)
        for bad in (['000001.SH'],['920085.BJ','920085.BJ']):
            value['fresh_symbols']=bad
            with self.assertRaises(ValueError): decode(json.dumps(value).encode(),'a'*64,'b'*64,1000)

    def test_lease_must_match_scope_and_be_fresh(self):
        value=dict(schema='terminal-daily-supplement-lease-v1',index_key='a'*64,
                   plan_sha256='b'*64,run_id='c'*32,expires_at=1120)
        payload=json.dumps(value).encode()
        self.assertEqual(decode(payload,'a'*64,'b'*64,1000),value)
        for index,plan,now in (('d'*64,'b'*64,1000),('a'*64,'e'*64,1000),
                               ('a'*64,'b'*64,1110),('a'*64,'b'*64,900)):
            with self.assertRaises(ValueError):
                decode(payload,index,plan,now)


if __name__=='__main__':
    unittest.main()
