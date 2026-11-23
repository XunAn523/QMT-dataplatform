import gzip
import json
from pathlib import Path
import tempfile
import unittest

from replay_hikyuu_detail_time_rules import model, ordered_pages


class ReplayTests(unittest.TestCase):
    def test_twenty_first_record_overflows(self):
        for clock in ('10:00','15:00'):
            result=model([dict(time=clock,price=1,vol=1)]*21)
            self.assertEqual(result['counts']['kept_rows'],20)
            self.assertEqual(result['counts']['SECOND_OVERFLOW'],1)

    def test_new_minute_resets_seconds(self):
        result=model([dict(time='10:00',price=1,vol=1)]*20+[dict(time='10:01',price=1,vol=1)])
        self.assertEqual(result['counts']['kept_rows'],21)

    def test_zero_volume_not_dropped(self):
        self.assertEqual(model([dict(time='15:00',price=1,vol=0)])['counts']['kept_rows'],1)

    def test_revisit_minute_duplicate_is_reported(self):
        rows=[dict(time=t,price=1,vol=1) for t in ('10:00','10:01','10:00')]
        result=model(rows)['counts']
        self.assertEqual(result['DUPLICATE_SYNTHETIC_TIME'],1)
        self.assertEqual(result['minute_order_reversals'],1)

    def test_invalid_price_filtered(self):
        self.assertEqual(model([dict(time='10:00',price=0,vol=1)])['counts']['PRICE_OR_VOLUME_FILTER'],1)

    def test_pages_prepend_not_append_and_reread_ignored(self):
        first=[dict(time='14:00',price=1,vol=1)]
        older=[dict(time='10:00',price=1,vol=1)]
        events=[dict(method='get_history_transaction_data',args=[1,'600030',offset,2000,20261023],rows=rows)
                for offset,rows in ((0,first),(2000,older),(4000,[]),(4000,[]),(0,first))]
        with tempfile.TemporaryDirectory() as directory:
            path=Path(directory)/'requests.jsonl.gz'
            with gzip.open(path,'wt') as stream:
                stream.write('\n'.join(map(json.dumps,events)))
            self.assertEqual(ordered_pages(path,'SH600030',20261023,first+older),older+first)
            with self.assertRaisesRegex(ValueError,'match'):
                ordered_pages(path,'SH600030',20261023,older+first)

    def test_empty_day(self):
        self.assertEqual(model([])['counts']['input_rows'],0)


if __name__=='__main__':
    unittest.main()
