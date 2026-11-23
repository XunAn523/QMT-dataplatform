import unittest
from unittest.mock import patch

from historical.hikyuu.ingest.daily_market_dispatch import dispatch
from historical.hikyuu.ingest.market_daily_holdings import HOLDINGS


class DispatchTests(unittest.TestCase):
    def test_holdings_are_yielded_before_remaining_market_and_one_at_a_time(self):
        symbols=list(HOLDINGS)+['000001.SH']
        entries=[dict(code=code,folder=code,bundle_sha256='a'*64) for code in ('000001.SH',HOLDINGS[1],HOLDINGS[0])]
        def load(folder,sha): return dict(code=folder,trade_day='2026-11-04'),{}
        def process(db,folder,*args,**kwargs): return dict(status='SYMBOL_VERIFIED',code=folder)
        with patch('historical.hikyuu.ingest.daily_market_dispatch.load_bundle',side_effect=load), \
             patch('historical.hikyuu.ingest.daily_market_dispatch.process_symbol',side_effect=process) as worker:
            stream=dispatch(None,entries,symbols,'2026-11-04','work',calendar_check=None,lock_factory=None)
            first=next(stream)
            self.assertEqual((first['code'],first['phase'],worker.call_count),(HOLDINGS[0],'HOLDINGS',1))
            rest=list(stream)
        self.assertEqual([r['code'] for r in rest],[HOLDINGS[1],'000001.SH'])
        self.assertEqual(rest[-1]['phase'],'REMAINING_MARKET')

    def test_one_invalid_bundle_does_not_prevent_later_symbols(self):
        entries=[dict(code=code,folder=code,bundle_sha256='a'*64) for code in HOLDINGS[:2]]
        def load(folder,sha):
            if folder == HOLDINGS[0]: raise ValueError('bad data')
            return dict(code=folder,trade_day='2026-11-04'),{}
        with patch('historical.hikyuu.ingest.daily_market_dispatch.load_bundle',side_effect=load), \
             patch('historical.hikyuu.ingest.daily_market_dispatch.process_symbol',return_value=dict(status='SYMBOL_VERIFIED')):
            results=list(dispatch(None,entries,list(HOLDINGS),'2026-11-04','work',calendar_check=None,lock_factory=None))
        self.assertEqual([r['status'] for r in results],['SYMBOL_REQUIRES_REVIEW','SYMBOL_VERIFIED'])


if __name__ == '__main__':
    unittest.main()
