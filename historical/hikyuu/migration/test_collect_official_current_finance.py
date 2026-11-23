"""Ensure official finance harvesting is redirected to a collecting sink."""
import unittest

from collect_official_current_finance import CollectOnly, OFFICIAL_FINANCE_TYPES, validate_candidates


class ReadDB:
    def rows(self, sql):
        if not sql.startswith('SELECT '): raise AssertionError('Read-only expected')
        return [{'code':'600000'}]


class CurrentFinanceTests(unittest.TestCase):
    def test_sink_only_accepts_stkfinance(self):
        sink=CollectOnly(ReadDB())
        self.assertEqual(sink.query("select code from hku_base.stock").result_rows,[('600000',)])
        context=sink.create_insert_context(table='stkfinance',database='hku_base',
                                           data=[('SH','600000',20261014)])
        sink.insert(context=context)
        self.assertEqual(sink.records,[('SH','600000',20261014)])
        for sql in ('delete from hku_base.stock','select * from hku_data.min_k'):
            with self.assertRaises(ValueError): sink.query(sql)
        with self.assertRaises(ValueError):
            sink.create_insert_context(table='day_k',database='hku_data',data=[])

    def test_candidate_identity_and_missing_coverage(self):
        self.assertEqual(OFFICIAL_FINANCE_TYPES,(1,2,3,8,9,11))
        stocks=[{'market':'SH','code':'600000','type':1,'valid':1},
                {'market':'SH','code':'600001','type':1,'valid':1},
                {'market':'SH','code':'000001','type':2,'valid':1}]
        record=('SH','600000',20261014,1.5)
        rows,held,missing=validate_candidates([record],['market','code','updated_date','value'],stocks,'SH')
        self.assertEqual(rows[0]['updated_date'],20261014)
        self.assertEqual(held,[])
        self.assertEqual(missing,[('SH','000001'),('SH','600001')])
        rows,held,missing=validate_candidates([record,('SH','000001',0,0.0)],
                ['market','code','updated_date','value'],stocks,'SH')
        self.assertEqual(len(rows),1)
        self.assertEqual(held[0]['source']['code'],'000001')
        self.assertEqual(held[0]['stock_type'],2)
        self.assertEqual(missing,[('SH','600001')])
        for bad in ([record,record],[('SH','600099',20261014,1.5)],
                    [('SH','600000',20261014,float('nan'))]):
            with self.assertRaises(ValueError):
                validate_candidates(bad,['market','code','updated_date','value'],stocks,'SH')


if __name__=='__main__': unittest.main()
