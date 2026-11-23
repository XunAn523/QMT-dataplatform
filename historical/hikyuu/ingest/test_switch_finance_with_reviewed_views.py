import hashlib
import unittest

from historical.hikyuu.ingest.switch_finance_with_reviewed_views import FinanceViewReview, validate_rehearsal


class FinanceReviewTests(unittest.TestCase):
    def setUp(self):
        self.captured = [dict(name=name, engine='View', uuid=name, create_table_query='CREATE VIEW ' + name)
                         for name in ('historyfinance_v', 'historyfinance_wide')]
        old = {r['name']: 'old' for r in self.captured}
        new = {r['name']: 'new' for r in self.captured}
        self.raw = b'pinned views'
        self.rehearsal = dict(status='FINANCE_VIEW_EXCHANGE_REHEARSAL_PASSED', production_writes=False,
                              scratch_removed=True, view_report_sha256=hashlib.sha256(self.raw).hexdigest(),
                              views=list(old), before=old, candidate_control=new, after_exchange=new,
                              after_rollback=old)

    def test_rehearsal_must_match_report_and_restore_views(self):
        validate_rehearsal(self.raw, self.captured, self.rehearsal)
        with self.assertRaises(ValueError):
            validate_rehearsal(b'changed', self.captured, self.rehearsal)
        with self.assertRaises(ValueError):
            validate_rehearsal(self.raw, self.captured, dict(self.rehearsal, after_exchange=self.rehearsal['before']))

    def test_requires_exact_reviewed_dependencies_and_view_definitions(self):
        review = FinanceViewReview(self.captured)
        review.check_references(['hku_base.historyfinance_v', 'hku_base.historyfinance_wide'])
        with self.assertRaises(ValueError):
            review.check_references(['hku_base.historyfinance_v', 'hku_base.unknown'])

        class FakeDB:
            def __init__(self, views): self.views = views
            def rows(self, sql):
                if 'FROM system.tables' in sql: return self.views
                if 'FROM system.columns' in sql: return [dict(name='market'), dict(name='code')]
                return [dict(rows=4, city_sum='1', sip_sum='2')]

        self.assertEqual(len(review.snapshot(FakeDB(self.captured))), 2)
        modified = [dict(row) for row in self.captured]
        modified[0]['uuid'] = 'different'
        with self.assertRaises(ValueError):
            review.snapshot(FakeDB(modified))


if __name__ == '__main__':
    unittest.main()
