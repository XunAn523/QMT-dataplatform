import unittest

from historical.hikyuu.ingest.prepare_market_quarter_plan import PLAN_SHA, derive


class QuarterPlanTests(unittest.TestCase):
    def inputs(self):
        securities = [dict(symbol='000001.SH', name='index', category='index', type=2, valid=1,
                           recorded_start=19901219, recorded_end=99999999),
                      dict(symbol='920339.BJ', name='stock', category='stock', type=11, valid=1,
                           recorded_start=20221117, recorded_end=99999999),
                      dict(symbol='920999.BJ', name='unknown', category='stock', type=11, valid=0,
                           recorded_start=20210101, recorded_end=99999999)]
        records = [dict(code='000001.SH', status='OBSERVED', identity_matches=True,
                        ExchangeID='SH', open_date_valid=False),
                   dict(code='920339.BJ', status='OBSERVED', identity_matches=True,
                        ExchangeID='BJ', open_date_valid=True, OpenDate='20221117'),
                   dict(code='920999.BJ', status='NO_INSTRUMENT_DETAIL')]
        plan = dict(securities=securities, policies={'index_volume': 'SOURCE_UNCHANGED'})
        metadata = dict(status='TERMINAL_MARKET_METADATA_CAPTURED_NO_DOWNLOAD',
            production_writes=False, market_data_downloaded=False, cache_deleted=False,
            plan_sha256=PLAN_SHA, symbols=records,
            counts=dict(OBSERVED=2, NO_INSTRUMENT_DETAIL=1))
        return plan, metadata

    def test_quarter_plan_preserves_all_identities_and_source_volume(self):
        plan, meta = self.inputs()
        result, groups, beijing = derive(plan, meta)
        self.assertEqual(len(result['windows']), 9)
        self.assertEqual(result['provisional_tasks'], 27)
        self.assertEqual(result['volume_policy'], 'SOURCE_UNCHANGED')
        self.assertEqual(result['securities'][-1]['terminal_status'], 'NO_INSTRUMENT_DETAIL')
        self.assertEqual(beijing['same_date'], 1)
        self.assertEqual(beijing['terminal_open_date_unavailable'], 1)

    def test_order_or_count_tampering_is_rejected(self):
        plan, meta = self.inputs()
        meta['symbols'].reverse()
        with self.assertRaises(ValueError):
            derive(plan, meta)
        plan, meta = self.inputs()
        meta['counts'] = {'OBSERVED': 3}
        with self.assertRaises(ValueError):
            derive(plan, meta)


if __name__ == '__main__':
    unittest.main()
