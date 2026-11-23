import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import Mock, patch
import inspect_weight_review as m
import weight_review_ledger as ledger
from test_classify_weight_changes import row


class EvidenceTests(unittest.TestCase):
    def value(self):
        value = ledger.empty()
        value['holds']['SH.688316'] = dict(symbol=['SH', '688316'], status='HELD_REQUIRES_REVIEW',
                                          latest_events=[], latest_evidence='/old')
        return value

    def test_capture_preserves_native_and_target_without_writes(self):
        value = self.value()
        db = Mock()
        db.rows.return_value = [row()]
        api = Mock()
        api.get_xdxr_info.return_value = [dict(year=2026, month=9, day=30, category=5)]
        with tempfile.TemporaryDirectory() as tmp, patch.object(ledger, 'load', return_value=value), \
             patch.object(m, 'durable_json', side_effect=lambda p, v: p.write_text(json.dumps(v))):
            result = m.capture(db, api, Path(tmp))
            self.assertTrue(result['all_native_stable_nonempty'])
            packet = json.loads((Path(result['report_directory']) / 'SH.688316.json').read_text())
            self.assertEqual(packet['target'], [row()])
            self.assertEqual(packet['native_first'], packet['native_second'])
            self.assertFalse(result['production_writes'])
            db.request.assert_not_called()
            self.assertEqual(api.get_xdxr_info.call_count, 2)

    def test_empty_native_is_recorded_without_approval(self):
        db, api = Mock(), Mock()
        db.rows.return_value = [row()]
        api.get_xdxr_info.return_value = []
        with tempfile.TemporaryDirectory() as tmp, patch.object(ledger, 'load', return_value=self.value()), \
             patch.object(m, 'durable_json', side_effect=lambda p, v: p.write_text(json.dumps(v))):
            result = m.capture(db, api, Path(tmp))
            self.assertFalse(result['all_native_stable_nonempty'])
            self.assertTrue(result['status'].endswith('NOT_APPROVED'))

    def test_target_change_marks_capture_stopped(self):
        db, api = Mock(), Mock()
        db.rows.side_effect = [[row()], [row(date=20260930)]]
        api.get_xdxr_info.return_value = []
        with tempfile.TemporaryDirectory() as tmp, patch.object(ledger, 'load', return_value=self.value()), \
             patch.object(m, 'durable_json', side_effect=lambda p, v: p.write_text(json.dumps(v))):
            with self.assertRaisesRegex(ValueError, 'Target changed'):
                m.capture(db, api, Path(tmp))
            report = json.loads(next(Path(tmp).glob('capture_*/report.json')).read_text())
            self.assertEqual(report['status'], 'REVIEW_CAPTURE_STOPPED_NO_DB_WRITES')

    def test_quality_never_claims_full_acceptance(self):
        value = self.value()
        value['legacy_suogu']['SZ.000523.20051230'] = dict(key=['SZ', '000523', 20051230])
        held = ledger.quality_for(value, 'SH.688316')
        legacy = ledger.quality_for(value, 'SZ.000523')
        clear = ledger.quality_for(value, 'SH.600000')
        self.assertTrue(held['incremental_weight_updates_held'])
        self.assertTrue(legacy['adjustment_review_required'])
        self.assertFalse(legacy['incremental_weight_updates_held'])
        self.assertEqual(clear['status'], 'NO_KNOWN_REVIEW_FLAGS')
        self.assertTrue(all(not x['full_adjustment_acceptance'] for x in [held, legacy, clear]))
        with self.assertRaises(ValueError):
            ledger.quality_for(value, "SH.688316' OR 1")


if __name__ == '__main__':
    unittest.main()
