import unittest
from unittest.mock import patch
from import_first_daily_batch import Database, EPOCH, canonical, classify, should_send


class ProductionBatchTests(unittest.TestCase):
    def setUp(self):
        self.row=dict(market='SH',code='600000',date=EPOCH,open=10000,high=10000,
                      low=10000,close=10000,amount=123000,volume=123000)

    def test_empty_new_batch_is_sendable(self):
        self.assertTrue(should_send(classify([], [self.row]),False))

    def test_exact_repeat_never_sends(self):
        for attempted in (True,False):
            self.assertFalse(should_send(classify([self.row],[self.row]),attempted))

    def test_unknown_outcome_never_retries(self):
        with self.assertRaises(ValueError): should_send('EMPTY',True)

    def test_duplicates_and_conflicts_never_append(self):
        for target in ([self.row,self.row],[dict(self.row,volume=1)], [dict(self.row,date=EPOCH+28800)]):
            self.assertEqual(classify(target,[self.row]),'CONFLICT')
            with self.assertRaises(ValueError): should_send(classify(target,[self.row]),False)

    def test_other_dates_do_not_become_collisions(self):
        self.assertEqual(classify([dict(self.row,date=EPOCH+86400)],[self.row]),'EMPTY')

    def test_http_uint64_strings_compare_exactly(self):
        row=dict(self.row,volume=str(2**63+1))
        self.assertEqual(canonical([row])[0]['volume'],2**63+1)

    def test_write_only_targets_explicit_table_with_synchronous_settings(self):
        db=Database(dict(url='http://127.0.0.1:8123',usr='test',pwd=''))
        with patch.object(db,'request',return_value='') as send:
            db.insert_once([self.row],'unique-test-id')
            sql,settings=send.call_args.args
            self.assertTrue(sql.startswith('INSERT INTO hku_data.day_k (market,code,date,open,high,low,close,amount,volume) FORMAT JSONEachRow\n'))
            self.assertEqual(settings['async_insert'],0)
            self.assertEqual(settings['query_id'],'unique-test-id')
            send.assert_called_once()

    def test_read_interface_rejects_mutations(self):
        db=Database(dict(url='http://127.0.0.1:8123',usr='test',pwd=''))
        with patch.object(db,'request') as send:
            with self.assertRaises(ValueError): db.rows('DELETE FROM hku_data.day_k')
            send.assert_not_called()


if __name__ == '__main__': unittest.main()
