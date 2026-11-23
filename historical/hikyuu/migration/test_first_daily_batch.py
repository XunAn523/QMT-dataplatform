import unittest
from prepare_first_daily_batch import EPOCH, assemble, convert


class BatchTests(unittest.TestCase):
    def setUp(self):
        self.row = dict(symbol='600000.SH', exchange='SH', trade_date='2024-03-07',
            bar_time='2024-03-07 00:00:00', epoch_seconds=str(EPOCH), qmt_time_ms=str(EPOCH*1000),
            open='9.350', high='9.430', low='9.250', close='9.280', amount='625374762.21',
            volume='670365', quality_status='valid')
        self.stocks = [dict(market='SH',code='600000',type=1)]

    def test_precise_conversion(self):
        result, rounded, loss = convert(self.row)
        self.assertEqual((result['open'],result['amount'],result['volume']), (9350,625374762,670365000))
        self.assertEqual(str(loss),'0.21')
        self.assertEqual(rounded,0)

    def test_duplicate_published_source_stops_batch(self):
        with self.assertRaises(ValueError): assemble([self.row,self.row],self.stocks,[])

    def test_missing_metadata_is_held(self):
        candidates, held, _, _ = assemble([self.row],[],[])
        self.assertFalse(candidates)
        self.assertEqual(len(held),1)

    def test_existing_wrong_clock_is_collision(self):
        target, _, _ = convert(self.row)
        target['date'] += 28800
        _, _, collisions, _ = assemble([self.row],self.stocks,[target])
        self.assertEqual(len(collisions),1)
        self.assertFalse(collisions[0]['identical_at_midnight'])

    def test_identical_target_still_blocks_blind_append(self):
        target, _, _ = convert(self.row)
        _, _, collisions, _ = assemble([self.row],self.stocks,[target])
        self.assertTrue(collisions[0]['identical_at_midnight'])

    def test_dates_and_numeric_bounds(self):
        for field,value in [('epoch_seconds',str(EPOCH-86400)),('qmt_time_ms','0'),
                            ('volume','1.5'),('volume',str(2**64)),('amount','NaN'),
                            ('low','10'),('quality_status','invalid')]:
            with self.subTest(field=field,value=value), self.assertRaises(ValueError):
                convert(dict(self.row, **{field:value}))

    def test_preparation_repeats_without_changing_inputs(self):
        first = assemble([self.row],self.stocks,[])
        second = assemble([self.row],self.stocks,[])
        self.assertEqual(first,second)
        self.assertEqual(self.row['volume'],'670365')


if __name__ == '__main__':
    unittest.main()
