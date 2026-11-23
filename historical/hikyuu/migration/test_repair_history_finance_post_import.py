"""Guards for the reviewed post-import historyfinance repair."""
from collections import Counter
import unittest
from unittest.mock import Mock, patch

import repair_history_finance_post_import as repair


class PostImportHistoryFinanceRepairTests(unittest.TestCase):
    def test_reviewed_drift_accepts_balanced_superset_and_hashes_it(self):
        extra = Counter(repair.EXPECTED_EXTRA)
        missing = Counter(repair.EXPECTED_MISSING)
        extra[('SZ', '000001', 20150101, 20141231, 2336, 'extra')] = 1
        missing[('SZ', '000001', 20150101, 20141231, 2336, 'missing')] = 1
        result = repair.validate_reviewed_drift(extra, missing)
        self.assertEqual((result['extra_rows'], result['missing_rows']), (2, 2))
        self.assertEqual(result['affected_file_dates'], 1)
        self.assertEqual(result['drift_sha256'], repair.drift_digest(extra, missing))

        reversed_extra = Counter(dict(reversed(list(extra.items()))))
        reversed_missing = Counter(dict(reversed(list(missing.items()))))
        self.assertEqual(repair.drift_digest(reversed_extra, reversed_missing),
                         result['drift_sha256'])

    def test_reviewed_drift_rejects_missing_anchor_or_unbalanced_rows(self):
        with self.assertRaisesRegex(ValueError, 'inconsistent'):
            repair.validate_reviewed_drift(
                Counter(), Counter(repair.EXPECTED_MISSING))
        with self.assertRaisesRegex(ValueError, 'inconsistent'):
            repair.validate_reviewed_drift(
                Counter(repair.EXPECTED_EXTRA),
                Counter(repair.EXPECTED_MISSING) + Counter({
                    ('SZ', '000001', 1, 20141231, 2336, 'other'): 1}))

    @patch.object(repair, 'original_restore_receipt', return_value={
        'restored_uuid': 'live-uuid', 'backup_uuid': 'old-backup-uuid'})
    @patch.object(repair, 'table_identities', return_value={
        'historyfinance': 'live-uuid',
        'historyfinance_restore_20261015': 'old-backup-uuid'})
    @patch.object(repair.restore, 'current_fingerprint', return_value={
        'rows': 1, 'city_sum': '1', 'sip_sum': '2'})
    @patch.object(repair.restore, 'target_groups', return_value={20141231: 1})
    @patch.object(repair, 'target_signature')
    @patch.object(repair.restore, 'checked_source')
    @patch.object(repair.restore, 'quiet_writers')
    @patch.object(repair.restore, 'check_schema')
    @patch.object(repair, 'durable_json')
    def test_preflight_is_read_only_and_records_exact_incident(
            self, durable, _schema, _quiet, checked_source, target_signature,
            _groups, _fingerprint, _identities, _receipt):
        source_row = (20141231, 'SH603083', 20171023, b'official')
        checked_source.return_value = [source_row]
        source = repair.source_signature([source_row], 20141231)
        expected_key = next(iter(source))
        repair_key = next(iter(repair.EXPECTED_EXTRA))
        with (patch.object(repair.restore, 'EXPECTED_ROWS', 1),
              patch.object(repair, 'EXPECTED_EXTRA', Counter({repair_key: 1})),
              patch.object(repair, 'EXPECTED_MISSING', Counter({expected_key: 1}))):
            target_signature.return_value = Counter({repair_key: 1})
            db = Mock()
            result = repair.preflight(
                db, [({'file_date': 20141231}, {'unused': True})])
        self.assertEqual(result['status'], 'RESTORE_PREFLIGHT_VERIFIED_NO_WRITES')
        self.assertFalse(result['production_writes'])
        self.assertEqual(result['reviewed_extra_rows'], 1)
        self.assertEqual(result['reviewed_missing_rows'], 1)
        db.request.assert_not_called()
        durable.assert_called_once()


if __name__ == '__main__':
    unittest.main()
