from contextlib import redirect_stdout
import copy
import gzip
import io
import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import Mock, patch

import review_hikyuu_tdx_extended_plan as task


def save(path, value):
    path.write_text(json.dumps(value), encoding='utf-8')


def lines(path, values):
    with gzip.open(path, 'wt', encoding='utf-8') as stream:
        for value in values:
            stream.write(json.dumps(value)+'\n')


def fixture():
    identity = dict(kind='EQUITY', market='SZ', code='000001', name='test')
    before = dict(market='SZ', code='000001', valid=1, startDate=20240307, endDate=99999999)
    proof = dict(market='SZ', code='000001', live_rows=1, live_before_sha256='pinned')
    plan = dict(captured_through='2026-10-21', scope=[identity], metadata_before=[before],
        periods={'DAY':{'EQUITY':dict(conflicting=1)}}, batches=[dict(period='DAY', missing=1,
            identities=[proof])])
    comparison = dict(identity, period='DAY', missing=1, conflicting=1, missing_first='1992-01-02',
        live_first='2024-03-07', live_last='2026-10-21', source_first='1992-01-02',
        source_last='2026-08-31', source_behind_live=True, source_empty_with_live=False,
        **{key:proof[key] for key in ('live_rows','live_before_sha256')})
    conflict = dict(identity, period='DAY', date='2024-03-07', action='KEEP_EXISTING_NO_OVERWRITE',
        source=[1709740800,1000,1000,1000,1000,2000,3000],
        live=[[1709740800,1000,1000,1000,1000,2000,300000]])
    return plan, comparison, conflict


class ReviewTests(unittest.TestCase):
    def test_differences_are_classified_without_modifying_either_payload(self):
        _, _, conflict = fixture()
        source, live = conflict['source'], conflict['live'][0]
        untouched = copy.deepcopy((source, live))
        self.assertEqual(task.difference_profile(source, live), ('TURNOVER_ONLY', {'volume':-297000}))
        self.assertEqual((source, live), untouched)
        source = source.copy()
        source[1] += 1
        self.assertEqual(task.difference_profile(source, live)[0], 'PRICE_DELTA_AT_MOST_ONE_STORED_UNIT')
        source[1] += 1
        self.assertEqual(task.difference_profile(source, live)[0], 'PRICE_DELTA_ABOVE_ONE_STORED_UNIT')
        with self.assertRaisesRegex(ValueError, 'identical'):
            task.difference_profile(live, live)
        with self.assertRaises(ValueError):
            task.difference_profile(source[1:], live)

    def test_profiles_measure_unit_ratios_and_validate_counts_and_scope(self):
        plan, _, conflict = fixture()
        with tempfile.TemporaryDirectory(dir=Path.cwd()) as directory:
            path = Path(directory)/'conflicts.gz'
            lines(path, [conflict])
            profile = task.review_conflicts(path, plan)[0]
            self.assertEqual(profile['fields']['volume']['source_times_100_equals_live'], 1)
            self.assertEqual(profile['fields']['volume']['max_abs_delta'], 297000)
            self.assertEqual(profile['categories'], {'TURNOVER_ONLY':1})
            lines(path, [])
            with self.assertRaisesRegex(ValueError, 'count'):
                task.review_conflicts(path, plan)
            lines(path, [dict(conflict, period='1MIN')])
            with self.assertRaisesRegex(ValueError, 'period'):
                task.review_conflicts(path, plan)
            lines(path, [dict(conflict, action='OVERWRITE')])
            with self.assertRaisesRegex(ValueError, 'action'):
                task.review_conflicts(path, plan)

    def test_metadata_uses_day_minimum_and_keeps_all_other_fields(self):
        plan, comparison, _ = fixture()
        with tempfile.TemporaryDirectory(dir=Path.cwd()) as directory:
            path = Path(directory)/'comparisons.gz'
            lines(path, [comparison])
            proposals, held, tails = task.review_metadata(path, plan)
            self.assertFalse(held)
            self.assertEqual(len(tails), 1)
            self.assertEqual(proposals[0]['proposed'], dict(plan['metadata_before'][0], startDate=19920102))
            self.assertIn('NOT_AN_IPO_ASSERTION', proposals[0]['basis'])
            # If existing stored DAY already starts earlier, its date wins.
            lines(path, [dict(comparison, live_first='1991-01-02')])
            self.assertEqual(task.review_metadata(path, plan)[0][0]['proposed']['startDate'], 19910102)
            plan['metadata_before'][0]['valid'] = 0
            proposals, held, _ = task.review_metadata(path, plan)
            self.assertFalse(proposals)
            self.assertEqual(len(held), 1)
            self.assertEqual(held[0]['proposed']['valid'], 0)

    def test_long_period_does_not_define_metadata_start(self):
        plan, comparison, _ = fixture()
        plan['batches'][0]['period'] = 'YEAR'
        plan['periods'] = {'YEAR':{'EQUITY':dict(conflicting=1)}}
        with tempfile.TemporaryDirectory(dir=Path.cwd()) as directory:
            path = Path(directory)/'comparisons.gz'
            lines(path, [dict(comparison, period='YEAR')])
            self.assertEqual(task.review_metadata(path, plan), ([], [], []))

    def test_metadata_rejects_changed_proof_missing_identity_or_wrong_totals(self):
        plan, comparison, _ = fixture()
        with tempfile.TemporaryDirectory(dir=Path.cwd()) as directory:
            path = Path(directory)/'comparisons.gz'
            for values in ([], [comparison, comparison], [dict(comparison, live_before_sha256='changed')],
                           [dict(comparison, missing=2)]):
                with self.subTest(values=values):
                    lines(path, values)
                    with self.assertRaises(ValueError):
                        task.review_metadata(path, plan)

    def test_latest_native_zero_turnover_is_flagged_and_never_redated(self):
        identity = dict(market='SH', code='501023')
        old = dict(year=2021, month=10, day=11, hour=0, minute=0,
                   open=1.185, high=1.185, low=1.185, close=1.185, amount=1000, vol=100)
        native = dict(old, year=2026, month=10, day=22, amount=5.877471754111438e-39,
                      vol=5.877471754111438e-39)
        api = Mock(get_security_bars=Mock(return_value=[old, native]))
        before = copy.deepcopy(native)
        result = task.inspect_latest(api, identity, '2026-10-21')
        self.assertEqual(result['latest'], '2026-10-22')
        self.assertEqual(result['last_on_or_before_capture_cutoff'], '2021-10-11')
        self.assertTrue(result['encoded_zero_turnover'])
        self.assertTrue(result['flat_ohlc'])
        self.assertEqual(native, before)
        api.get_security_bars.assert_called_once_with(9, 1, '501023', 0, 800)
        api.get_security_bars.return_value = None
        with self.assertRaises(ConnectionError):
            task.inspect_latest(api, identity, '2026-10-21')
        api.get_security_bars.return_value = [native, native]
        with self.assertRaises(ValueError):
            task.inspect_latest(api, identity, '2026-10-21')

    def test_plan_pin_and_candidate_bytes_must_match(self):
        with tempfile.TemporaryDirectory(dir=Path.cwd()) as directory:
            root = Path(directory)
            output = root/'run_test'
            output.mkdir()
            (output/'candidates').mkdir()
            candidate = output/'candidates/day-sz.rowbinary'
            candidate.write_bytes(b'x'*44)
            plan = dict(action='ADD_MISSING_KEYS_KEEP_ALL_EXISTING_VALUES', automatic_publication_allowed=False,
                batches=[dict(period='DAY', missing=1, file='candidates/day-sz.rowbinary', bytes=44,
                              sha256=task.sha256_file(candidate))])
            save(output/'plan.json', plan)
            digest = task.sha256_file(output/'plan.json')
            save(output/'report.json', dict(status=task.PLAN_SUCCESS, production_writes=False,
                                           plan_sha256=digest, missing_rows=1))
            with patch.object(task, 'PLAN_ROOT', root):
                self.assertEqual(task.load_plan(output, digest)[0], plan)
                with self.assertRaisesRegex(ValueError, 'acceptance hash'):
                    task.load_plan(output, 'wrong')
                candidate.write_bytes(b'y'*44)
                with self.assertRaisesRegex(ValueError, 'Candidate file changed'):
                    task.load_plan(output, digest)

    def test_end_to_end_review_retains_artifacts_and_fresh_failure_is_explicit(self):
        plan, comparison, conflict = fixture()
        report = dict(missing_rows=1, conflicting_existing_rows=1)
        with tempfile.TemporaryDirectory(dir=Path.cwd()) as directory:
            root = Path(directory)
            output = root/'out'
            output.mkdir()
            lines(root/'comparisons.jsonl.gz', [comparison])
            lines(root/'conflicts.jsonl.gz', [conflict])
            before = {path.name:path.read_bytes() for path in root.glob('*.gz')}
            with patch.object(task, 'load_plan', return_value=(plan, report)), \
                    patch.object(task, 'inspect_latest', side_effect=ConnectionError('unavailable')), \
                    patch.object(task, 'current_api'), patch.object(task, 'close_apis') as close, \
                    patch.object(task, 'durable_json', side_effect=save), redirect_stdout(io.StringIO()) as terminal:
                result = task.run(root, 'pinned', output)
            self.assertEqual(result['status'], task.SUCCESS)
            self.assertFalse(result['production_writes'])
            self.assertFalse(result['publication_authorized_by_this_script'])
            self.assertEqual(result['fresh_source_unavailable'], 1)
            self.assertEqual(result['metadata_proposals_by_kind'], {'EQUITY':1})
            self.assertEqual(len(terminal.getvalue().splitlines()), 1)
            self.assertEqual(before, {path.name:path.read_bytes() for path in root.glob('*.gz')})
            manifest = task.read(output/'evidence-sha256.json')
            self.assertEqual(len(manifest), 4)
            for name, digest in manifest.items():
                self.assertEqual(task.sha256_file(output/name), digest)
            close.assert_called_once()

    def test_initial_connection_failure_is_recorded_without_reconnecting_in_reset(self):
        plan, comparison, conflict = fixture()
        with tempfile.TemporaryDirectory(dir=Path.cwd()) as directory:
            root = Path(directory)
            output = root/'out'
            output.mkdir()
            lines(root/'comparisons.jsonl.gz', [comparison])
            lines(root/'conflicts.jsonl.gz', [conflict])
            with patch.object(task, 'load_plan', return_value=(plan, dict(missing_rows=1,
                    conflicting_existing_rows=1))), patch.object(task, 'current_api',
                    side_effect=ConnectionError('offline')) as connect, \
                    patch.object(task, 'close_apis'), patch.object(task, 'durable_json', side_effect=save), \
                    redirect_stdout(io.StringIO()):
                result = task.run(root, 'pinned', output)
            self.assertEqual(result['fresh_source_unavailable'], 1)
            connect.assert_called_once_with()


if __name__=='__main__':
    unittest.main()
