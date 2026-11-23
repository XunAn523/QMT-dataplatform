import unittest

from historical.hikyuu.ingest.rehearse_finance_view_exchange import control_ddl, verify_transition


class FinanceViewRehearsalTests(unittest.TestCase):
    def test_control_view_retargets_only_the_source_reference(self):
        ddl = ('CREATE VIEW `hku_base`.`historyfinance_v` (`code` String) AS '
               'SELECT code FROM `hku_base`.`historyfinance`')
        self.assertEqual(control_ddl(ddl, 'historyfinance_v'),
                         'CREATE VIEW hku_base.historyfinance_v_control (`code` String) AS '
                         'SELECT code FROM hku_base.finance_candidate')
        with self.assertRaises(ValueError):
            control_ddl(ddl.replace('`hku_base`.`historyfinance`', 'elsewhere'), 'historyfinance_v')

    def test_exchange_must_follow_candidate_and_rollback_must_restore(self):
        verify_transition('old', 'new', 'new', 'old')
        for values in [('old', 'old', 'old', 'old'), ('old', 'new', 'old', 'old'),
                       ('old', 'new', 'new', 'new')]:
            with self.subTest(values=values), self.assertRaises(ValueError):
                verify_transition(*values)


if __name__ == '__main__':
    unittest.main()
