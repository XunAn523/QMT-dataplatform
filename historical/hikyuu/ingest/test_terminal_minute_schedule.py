import unittest
from historical.hikyuu.ingest.terminal_minute_schedule import make_plan, acknowledge, totals
from historical.hikyuu.ingest.terminal_minute_ack import create_ack


class ScheduleTests(unittest.TestCase):
    def metadata(self):
        return dict(status='TERMINAL_INSTRUMENT_METADATA_CAPTURED_NO_DOWNLOAD', market_data_downloaded=False,
                    symbols=[dict(code=f'{i:06d}.SH', status='OBSERVED', identity_matches=True) for i in range(26)])

    def test_reverse_order_and_fixed_26_symbol_scope(self):
        plan = make_plan(self.metadata())
        self.assertEqual(len(plan['symbols']), 26)
        self.assertEqual(len(plan['windows']), 51)
        self.assertEqual(plan['windows'][0], dict(start='20240301', end='20240306'))
        self.assertEqual(plan['windows'][-1], dict(start='20200101', end='20200131'))
        for a, b in zip(plan['windows'], plan['windows'][1:]):
            self.assertGreater(a['start'], b['end'])

    def test_mismatched_instrument_never_enters_frozen_plan(self):
        data = self.metadata()
        data['symbols'][0]['identity_matches'] = False
        with self.assertRaises(ValueError):
            make_plan(data)

    def test_only_matching_delivered_chunk_can_be_acked(self):
        task = dict(status='DELIVERED', bundle_sha256='a'*64, code='600519.SH',
                    start='20240301', end='20240306', source_rows=1)
        receipt = dict(status='MINUTE_CHUNK_VERIFIED', bundle_sha256='a'*64,
                       code='600519.SH', start='20240301', end='20240306', source_rows=1,
                       inserted_rows=1, identical_rows=0, query_id='x')
        ack = create_ack(receipt)
        self.assertEqual(acknowledge(task, ack)['status'], 'ACK_VERIFIED')
        with self.assertRaises(ValueError):
            acknowledge(dict(task, status='SEALED'), ack)
        with self.assertRaises(ValueError):
            acknowledge(dict(task, end='20240305'), ack)
        self.assertEqual(totals([dict(status='ACK_VERIFIED'), dict(status='EMPTY_UNRESOLVED')])['ACK_VERIFIED'], 1)


if __name__ == '__main__':
    unittest.main()
