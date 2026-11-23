import unittest

from historical.hikyuu.ingest.long_period_revision_plan import assess_interrupted_revision, digest, plan_revision


class LongPeriodRevisionPlanTests(unittest.TestCase):
    def setUp(self):
        self.old = dict(market='SH', code='600519', date=1794067200, open=12000, high=12400,
                        low=11900, close=12300, amount=123456, volume=120000)
        self.new = dict(self.old, close=12400, amount=123999, volume=121000)
        body = dict(schema='terminal-daily-owned-period-receipt-v1', status='VERIFIED', table='week_k',
                    as_of='2026-11-02', snapshot_sha256='a'*64, row=self.old)
        self.receipt = dict(data=body, sha256=digest(body))

    def plan(self, rows, prior=None, candidate=None, day='2026-11-03'):
        return plan_revision('week_k', candidate or self.new, rows, as_of=day,
                             snapshot_sha256='b'*64, prior_receipt=prior)

    def test_owned_revision_is_candidate_not_an_authorized_write(self):
        result = self.plan([self.old], self.receipt)
        self.assertEqual(result['status'], 'GUARDED_REVISION_CANDIDATE')
        self.assertEqual(result['before'], self.old)
        self.assertEqual(result['after'], self.new)
        self.assertFalse(result['production_writes'])
        self.assertFalse(result['import_approved'])

    def test_foreign_conflicts_and_duplicate_keys_are_held(self):
        self.assertEqual(self.plan([self.old])['status'], 'UNOWNED_CONFLICT_REVIEW')
        self.assertEqual(self.plan([self.old, self.old], self.receipt)['status'], 'DUPLICATE_TARGET_REVIEW')
        self.assertEqual(self.plan([self.new], candidate=self.new)['status'], 'UNCHANGED_OWNERSHIP_UNKNOWN')

    def test_interrupted_or_external_change_does_not_blindly_retry(self):
        self.assertEqual(self.plan([], self.receipt)['status'], 'MISSING_OWNED_ROW_REVIEW')
        self.assertEqual(self.plan([self.new], self.receipt)['status'], 'OWNED_ROW_CHANGED_REVIEW')
        self.assertEqual(self.plan([self.old], self.receipt, day='2026-11-01')['status'], 'STALE_SOURCE_REVIEW')

    def test_missing_key_can_be_planned_but_not_published(self):
        result = self.plan([])
        self.assertEqual(result['status'], 'INSERT_CANDIDATE')
        self.assertFalse(result['import_approved'])

    def test_untrusted_receipt_or_unrelated_key_are_rejected(self):
        bad = dict(self.receipt, sha256='c'*64)
        with self.assertRaisesRegex(ValueError, 'integrity'):
            self.plan([self.old], bad)
        with self.assertRaisesRegex(ValueError, 'another key'):
            self.plan([dict(self.old, code='000001')])
        with self.assertRaises(ValueError):
            self.plan([self.old], candidate=dict(self.new, volume=True))

    def test_interruption_requires_settled_evidence_and_exact_postimage(self):
        plan = self.plan([self.old], self.receipt)
        self.assertEqual(assess_interrupted_revision(plan,[self.old],'PENDING')['status'], 'WAIT_FOR_MUTATION')
        self.assertEqual(assess_interrupted_revision(plan,[self.new],'UNKNOWN')['status'], 'AMBIGUOUS_OR_FAILED_REVIEW')
        self.assertEqual(assess_interrupted_revision(plan,[self.old],'SUCCEEDED_SETTLED')['status'], 'AMBIGUOUS_OR_FAILED_REVIEW')
        result = assess_interrupted_revision(plan,[self.new],'SUCCEEDED_SETTLED')
        self.assertEqual(result['status'], 'RECONCILED_CANDIDATE_REQUIRES_PROVENANCE_CHECK')
        self.assertFalse(result['retry_authorized'])
        self.assertFalse(result['receipt_authorized'])
        self.assertFalse(result['production_writes'])
        self.assertEqual(assess_interrupted_revision(plan,[self.new,self.new],'SUCCEEDED_SETTLED')['status'],
                         'TARGET_CARDINALITY_REVIEW')

    def test_mutation_status_is_not_inferred_from_row_values(self):
        plan = self.plan([self.old], self.receipt)
        self.assertEqual(assess_interrupted_revision(plan,[self.new],'FAILED')['status'], 'AMBIGUOUS_OR_FAILED_REVIEW')
        with self.assertRaises(ValueError):
            assess_interrupted_revision(plan,[self.new],'UNKNOWN_BUT_MATCHES')


if __name__ == '__main__':
    unittest.main()
