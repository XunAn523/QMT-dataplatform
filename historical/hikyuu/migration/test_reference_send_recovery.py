import unittest
from unittest.mock import Mock

from reference_send_recovery import confirm


class ReferenceSendRecoveryTests(unittest.TestCase):
    def setUp(self):
        self.row = dict(market='SZ',code='000001',updated_date=20261106,value=7)
        self.columns=list(self.row)
        self.query='hikyuu-daily-finance-insert-'+'a'*32

    def test_lost_response_is_recovered_only_after_query_finish_and_exact_rows(self):
        db=Mock()
        db.rows.side_effect=[[{'n':0}],[{'n':1}],[self.row]]
        wait=Mock()
        self.assertTrue(confirm(db,'stkfinance',self.columns,[self.row],self.query,1000,sleep=wait))
        wait.assert_called_once_with(1)
        self.assertIn("event_date >= toDate(toDateTime(700))", db.rows.call_args_list[0].args[0])

    def test_absent_finish_or_duplicate_target_never_confirms(self):
        db=Mock()
        db.rows.return_value=[{'n':0}]
        self.assertFalse(confirm(db,'stkfinance',self.columns,[self.row],self.query,1000,sleep=lambda _:None))
        db.rows.side_effect=[[{'n':1}],[self.row,self.row]]
        self.assertFalse(confirm(db,'stkfinance',self.columns,[self.row],self.query,1000,sleep=lambda _:None))

    def test_invalid_query_or_rows_are_rejected_before_read(self):
        db=Mock()
        for query in ("x' OR 1", 'hikyuu-daily-finance-insert-bad!'):
            with self.assertRaises(ValueError):
                confirm(db,'stkfinance',self.columns,[self.row],query,1000,sleep=lambda _:None)
        with self.assertRaises(ValueError):
            confirm(db,'stkfinance',self.columns,[self.row,self.row],self.query,1000,sleep=lambda _:None)
        db.rows.assert_not_called()


if __name__ == '__main__': unittest.main()
