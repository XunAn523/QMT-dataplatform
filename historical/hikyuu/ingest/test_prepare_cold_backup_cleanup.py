import unittest

from historical.hikyuu.ingest.prepare_cold_backup_cleanup import TARGETS, validate_audit, validate_backup


class BackupPreparationTests(unittest.TestCase):
    def test_audit_requires_full_matching_inventory_and_no_differences(self):
        report = dict(status='HIKYUU_COLD_LIVE_SAMPLE_AUDIT_PASSED', production_writes=False,
                      original_deleted=False, views_match_switch_sample=True,
                      live_backup_count_differences=[], live_row_count_changed_during_audit=[],
                      tables=[dict(table=a + '.' + b) for a, b in TARGETS])
        validate_audit(report)
        for invalid in (dict(report, views_match_switch_sample=False),
                        dict(report, tables=report['tables'][:-1]),
                        dict(report, live_backup_count_differences=['changed'])):
            with self.assertRaises(ValueError):
                validate_audit(invalid)

    def test_backup_must_match_snapshot_and_remain_stable(self):
        original = dict(rows=2, city_sum='a', sip_sum='b')
        parts = [dict(name='part', checksum='abc')]
        validate_backup(original, dict(original), parts, list(parts))
        with self.assertRaises(ValueError):
            validate_backup(original, dict(original, city_sum='different'), parts, parts)
        with self.assertRaises(ValueError):
            validate_backup(original, original, parts, [dict(name='other')])


if __name__ == '__main__':
    unittest.main()
