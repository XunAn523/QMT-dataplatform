import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch, Mock
import weight_review_ledger as ledger
from classify_weight_changes import classify, keyed
from test_classify_weight_changes import row
from sync_hikyuu_daily_reference_updates import isolated_weights
import sync_hikyuu_daily_reference_updates as publisher


class LedgerTests(unittest.TestCase):
    def test_latest_policy_persists_and_reloads_without_losing_history(self):
        before = self.initial()
        actual = keyed([row()], 'SH')
        _, _, _, classification = isolated_weights([row()], [], [], actual, latest=True)
        updated = ledger.observe(before, classification, actual, '/latest', 't2')
        with tempfile.TemporaryDirectory() as tmp, \
             patch.object(ledger, 'PATH', Path(tmp) / 'ledger.json'), \
             patch.object(ledger, 'durable_json', side_effect=lambda p, v: p.write_text(json.dumps(v))):
            ledger.save(updated)
            self.assertEqual(ledger.load(), updated)
            self.assertEqual(updated['holds'], before['holds'])
            self.assertEqual(updated['change_events'], before['change_events'])
            self.assertEqual(updated['update_policy'], 'LATEST_VALID_SOURCE')

    def test_unknown_policy_fields_and_release_states_still_rejected(self):
        for extra in ({'update_policy': 'UNKNOWN'}, {'update_policy': None}, {'unexpected': True}):
            value = dict(self.initial(), **extra)
            with tempfile.TemporaryDirectory() as tmp, patch.object(ledger, 'PATH', Path(tmp) / 'ledger.json'):
                ledger.PATH.write_text(json.dumps(dict(data=value, sha256=ledger.digest(value))))
                with self.assertRaisesRegex(ValueError, 'Unknown ledger'):
                    ledger.load()
                original = ledger.PATH.read_bytes()
                with self.assertRaisesRegex(ValueError, 'Unknown ledger'):
                    ledger.save(value)
                self.assertEqual(ledger.PATH.read_bytes(), original)

    def test_unknown_release_state_rejected_with_latest_policy(self):
        value = self.initial()
        value['update_policy'] = 'LATEST_VALID_SOURCE'
        value['holds']['SH.688316']['status'] = 'RELEASED'
        with self.assertRaisesRegex(ValueError, 'Unknown ledger'):
            ledger.validate_state(value)

    def initial(self):
        actual = keyed([row()], 'SH')
        classification = classify(keyed([row(date=20260930)], 'SH'), actual)
        return ledger.observe(ledger.empty(), classification, actual, '/audit1', 't1')

    def test_matching_source_never_clears_existing_hold(self):
        value = self.initial()
        actual = keyed([row()], 'SH')
        _, missing, changed, classification = isolated_weights([row(), row(date=20261102)],
            [row(date=20261102)], [], actual, ledger.held_symbols(value, 'SH'))
        self.assertEqual(missing, [])
        self.assertEqual(changed, [])
        value = ledger.observe(value, classification, actual, '/audit2', 't2')
        self.assertEqual(ledger.held_symbols(value, 'SH'), [['SH', '688316']])
        self.assertEqual(value['holds']['SH.688316']['first_seen'], 't1')

    def test_unchanged_review_deduplicates_events_but_keeps_latest_seen(self):
        value = self.initial()
        actual = keyed([row()], 'SH')
        classification = classify(keyed([row(date=20260930)], 'SH'), actual)
        value = ledger.observe(value, classification, actual, '/audit2', 't2')
        self.assertEqual(len(value['change_events']), 1)
        self.assertEqual(value['holds']['SH.688316']['last_seen'], 't2')
        changed = classify(keyed([row(date=20260929)], 'SH'), actual)
        value = ledger.observe(value, changed, actual, '/audit3', 't3')
        self.assertEqual(len(value['change_events']), 2)
        self.assertTrue(all(e['delivery_status'] == 'NOT_SENT' for e in value['change_events'].values()))

    def test_legacy_flags_survive_absence_from_next_scan(self):
        actual = keyed([row(suogu=.58)], 'SH')
        classification = classify(actual, actual)
        value = ledger.observe(ledger.empty(), classification, actual, '/a', 't1')
        self.assertEqual(value['holds'], {})
        self.assertEqual(len(value['legacy_suogu']), 1)
        self.assertEqual(len(ledger.observe(value, classification, {}, '/b', 't2')['legacy_suogu']), 1)

    def test_resolved_legacy_flag_is_excluded_but_other_flags_remain(self):
        actual = keyed([row(code='600861', date=20060609, suogu=.627),
                        row(code='600000', date=20060609, suogu=.7)], 'SH')
        value = ledger.observe(ledger.empty(), classify(actual, actual), actual, '/a', 't1')
        entry = value['legacy_suogu']['SH.600861.20060609']
        entry.update(status='RESOLVED_REVIEWED', resolution={
            'status': 'VERIFIED', 'resolution_id': 'plan_1',
            'repair_receipt_sha256': 'a' * 64, 'resolution_plan_sha256': 'b' * 64})
        quality = ledger.quality_for(value, 'SH.600861')
        self.assertEqual(quality['historical_suogu_dates'], [])
        self.assertFalse(quality['adjustment_review_required'])
        self.assertFalse(quality['full_adjustment_acceptance'])
        self.assertTrue(ledger.quality_for(value, 'SH.600000')['adjustment_review_required'])

    def test_reappearing_nonzero_legacy_value_reopens_and_notifies_once(self):
        original = row(code='600861', date=20060609, suogu=.627)
        actual = keyed([original], 'SH')
        classification = classify(actual, actual)
        value = ledger.observe(ledger.empty(), classification, actual, '/a', 't1')
        entry = value['legacy_suogu']['SH.600861.20060609']
        entry.update(status='RESOLVED_REVIEWED', resolution={
            'status': 'VERIFIED', 'resolution_id': 'plan_1',
            'repair_receipt_sha256': 'a' * 64, 'resolution_plan_sha256': 'b' * 64})
        reopened = ledger.observe(value, classification, actual, '/b', 't2')
        result = reopened['legacy_suogu']['SH.600861.20060609']
        self.assertEqual(result['status'], 'ADJUSTMENT_REQUIRES_REVIEW')
        self.assertEqual(result['resolution']['resolution_id'], 'plan_1')
        self.assertEqual(len(reopened['change_events']), 1)
        event = next(iter(reopened['change_events'].values()))
        self.assertEqual(event['delivery_status'], 'NOT_SENT')
        self.assertEqual(event['events'][0]['reason'], 'LEGACY_SUOGU_REAPPEARED')
        again = ledger.observe(reopened, classification, actual, '/c', 't3')
        self.assertEqual(len(again['change_events']), 1)
        self.assertTrue(ledger.quality_for(again, 'SH.600861')['adjustment_review_required'])

    def test_resolved_flag_missing_identity_cannot_silently_reopen(self):
        original = row(code='600861', date=20060609, suogu=.627)
        actual = keyed([original], 'SH')
        classification = classify(actual, actual)
        value = ledger.observe(ledger.empty(), classification, actual, '/a', 't1')
        value['legacy_suogu']['SH.600861.20060609']['status'] = 'RESOLVED_REVIEWED'
        self.assertTrue(ledger.quality_for(value, 'SH.600861')['adjustment_review_required'])
        with self.assertRaisesRegex(ValueError, 'resolution identity'):
            ledger.observe(value, classification, actual, '/b', 't2')

    def test_latest_policy_ignores_valid_updates_when_deduplicating_a_hold(self):
        old = [row(), row(date=20260701, bonus=100)]
        actual = keyed(old, 'SH')
        value = ledger.empty()
        for stamp, bonus in [('t1', 200), ('t2', 300)]:
            source = [row(date=20260930), row(date=20260701, bonus=bonus)]
            _, _, _, classification = isolated_weights(source, [source[0]], [source[1]], actual, latest=True)
            value = ledger.observe(value, classification, actual, '/evidence', stamp)
        self.assertEqual(len(value['change_events']), 1)
        events = next(iter(value['change_events'].values()))['events']
        self.assertTrue(events)
        self.assertFalse(any(event['reason'] == 'LATEST_VALID_SOURCE' for event in events))

    def test_missing_or_corrupted_ledger_blocks(self):
        with tempfile.TemporaryDirectory() as tmp, patch.object(ledger, 'PATH', Path(tmp) / 'ledger.json'):
            with self.assertRaisesRegex(ValueError, 'missing'):
                ledger.load()
            data = self.initial()
            ledger.PATH.write_text(json.dumps(dict(data=data, sha256='wrong')))
            with self.assertRaisesRegex(ValueError, 'integrity'):
                ledger.load()
            ledger.PATH.write_text(json.dumps(dict(data=data, sha256=ledger.digest(data))))
            self.assertEqual(ledger.load(), data)

    def test_old_plan_and_changed_ledger_rejected_before_writes(self):
        for version, fingerprint in [(2, ledger.digest(ledger.empty())), (3, 'old')]:
            with patch.object(publisher, 'assert_repair_clear'), \
                 patch.object(publisher, 'load_plan', return_value=(dict(isolate_weights=True,
                    schema_version=version, weight_review_ledger_sha256=fingerprint), {})), \
                 patch.object(ledger, 'load', return_value=ledger.empty()):
                db = Mock()
                with self.assertRaisesRegex(ValueError, 'fresh plan'):
                    publisher.publish(db, '/unused')
                db.request.assert_not_called()


if __name__ == '__main__':
    unittest.main()
