"""Summarize one pinned daily metadata review without network or database access."""
import argparse
from collections import Counter
import datetime as dt
import json
from pathlib import Path
import tempfile
from zoneinfo import ZoneInfo

from download_official_history_finance import load_pinned_manifest
from hikyuu_daily_incremental import BASE, CONTROL, durable_json, load_plan


EXAMPLE_LIMIT = 3
PINNED_HISTORY_MANIFEST = BASE / 'official_history_manifest_4j9gad4l'


def examples(value):
    return list(value or [])[:EXAMPLE_LIMIT]


def load_report(directory):
    directory = Path(directory).resolve()
    if not directory.is_relative_to(BASE.resolve()):
        raise ValueError('Metadata report is outside the migration evidence directory')
    report = json.loads((directory / 'report.json').read_text(encoding='utf-8'))
    if report.get('report_directory') != str(directory):
        raise ValueError('Metadata report directory receipt mismatch')
    return report


def summarize_directory(report):
    totals = Counter()
    affected = {}
    samples = {'missing': [], 'conflicting': [], 'wrong_type': []}
    fields = (
        ('missing_rows', 'missing', 'missing_examples'),
        ('conflicting_rows', 'conflicting', 'conflict_examples'),
        ('wrong_type_rows', 'wrong_type', 'wrong_type_examples'),
    )
    for source_name, source in sorted(report.get('sources', {}).items()):
        row = {}
        for count_name, output_name, example_name in fields:
            count = int(source.get(count_name, 0))
            totals[output_name] += count
            if count:
                row[output_name] = count
                samples[output_name].extend(
                    dict(item, source=source_name)
                    for item in source.get(example_name, []))
        if row:
            affected[source_name] = row
    return dict(
        totals=dict(sorted(totals.items())), affected_sources=affected,
        missing_examples=examples(samples['missing']),
        conflicting_examples=examples(samples['conflicting']),
        wrong_type_examples=examples(samples['wrong_type']))


def summarize_weights(metadata):
    result = {}
    for market, receipt in sorted(metadata.items()):
        report = load_report(receipt['report_directory'])
        result[market] = dict(
            status=report.get('status'),
            missing=int(report.get('missing_target_rows', 0)),
            changed=int(report.get('changed_value_rows', 0)),
            extra=int(report.get('extra_target_rows', 0)),
            missing_examples=examples(report.get('missing_examples')),
            changed_examples=examples(report.get('changed_examples')),
            extra_examples=examples(report.get('extra_examples')),
            candidate_rows=int(report.get('candidate_rows', 0)),
            candidate_sha256=report.get('candidate_sha256'),
            missing_by_code=examples(report.get('missing_by_code')),
            report_directory=report.get('report_directory'))
    return result


def summarize_current_finance(receipt):
    report = load_report(receipt['report_directory'])
    return dict(
        status=report.get('status'),
        source_rows=int(report.get('source_rows', report.get('source_rows_captured', 0))),
        target_rows=int(report.get('target_rows', 0)),
        missing_valid=int(report.get('missing_valid_date_rows', 0)),
        missing_invalid=int(report.get('missing_invalid_date_rows', 0)),
        changed=int(report.get('changed_source_rows', 0)),
        changed_valid=int(report.get('changed_valid_date_rows', 0)),
        changed_invalid=int(report.get('changed_invalid_date_rows', 0)),
        target_only=int(report.get('target_only_rows', 0)),
        missing_examples=examples(report.get('missing_examples')),
        changed_examples=examples(report.get('changed_examples')),
        target_only_examples=examples(report.get('target_only_examples')),
        source_identity_mismatches=int(report.get('source_identity_mismatches', 0)),
        source_identity_mismatch_examples=examples(
            report.get('source_identity_mismatch_examples')),
        report_directory=report.get('report_directory'))


def summarize_history(current_entries, pinned_entries, today):
    current = {row['filename']: row for row in current_entries}
    pinned = {row['filename']: row for row in pinned_entries}
    eligible = {name: row for name, row in current.items()
                if int(row['file_date']) <= today}
    missing = sorted(set(eligible) - set(pinned))
    changed = []
    field_counts = Counter()
    for name in sorted(set(eligible) & set(pinned)):
        fields = [field for field in ('file_date', 'bytes', 'md5')
                  if eligible[name].get(field) != pinned[name].get(field)]
        if fields:
            field_counts.update(fields)
            changed.append(dict(
                filename=name, changed_fields=fields,
                pinned_bytes=pinned[name].get('bytes'),
                current_bytes=eligible[name].get('bytes'),
                pinned_md5=pinned[name].get('md5'),
                current_md5=eligible[name].get('md5')))
    future = sorted(name for name, row in current.items()
                    if int(row['file_date']) > today)
    return dict(
        current_archives=len(current), pinned_archives=len(pinned),
        eligible_archives=len(eligible),
        new_eligible_count=len(missing), new_eligible_examples=missing[:EXAMPLE_LIMIT],
        changed_eligible_count=len(changed),
        changed_field_counts=dict(sorted(field_counts.items())),
        changed_eligible_examples=changed[:EXAMPLE_LIMIT],
        future_count=len(future), future_examples=future[:EXAMPLE_LIMIT])


def diagnose(plan_directory, emit=True):
    plan_directory = Path(plan_directory).resolve()
    plans_root = (CONTROL / 'plans').resolve()
    if not plan_directory.is_relative_to(plans_root):
        raise ValueError('Daily plan must be inside the reviewed plans directory')
    plan, receipt = load_plan(plan_directory)
    if plan.get('metadata', {}).get('ready') is not False:
        raise ValueError('Daily plan does not require metadata review')

    root = CONTROL / 'metadata-diagnoses'
    root.mkdir(parents=True, exist_ok=True)
    output = Path(tempfile.mkdtemp(prefix='run_', dir=root)).resolve()
    metadata = plan['metadata']
    directory_report = load_report(metadata['directory']['report_directory'])
    directory_summary = summarize_directory(directory_report)
    directory_summary['report_directory'] = directory_report['report_directory']
    history_report = load_report(metadata['history_finance']['report_directory'])
    pinned_entries, pinned_report = load_pinned_manifest(PINNED_HISTORY_MANIFEST)
    today = int(dt.datetime.now(ZoneInfo('Asia/Shanghai')).strftime('%Y%m%d'))
    history_summary = summarize_history(
        history_report.get('entries', []), pinned_entries, today)
    history_summary.update(
        current_manifest_sha256=history_report.get('manifest_sha256'),
        pinned_manifest_sha256=pinned_report.get('manifest_sha256'),
        report_directory=history_report.get('report_directory'))
    report = dict(
        status='HIKYUU_DAILY_METADATA_GAPS_DIAGNOSED_NO_DATABASE_WRITES',
        production_writes=False,
        plan_directory=str(plan_directory),
        plan_sha256=receipt.get('plan_sha256'),
        accepted_dates=plan.get('accepted_dates', []),
        directory=directory_summary,
        weights=summarize_weights(metadata['weights']),
        current_finance=summarize_current_finance(metadata['current_finance']),
        history_finance=history_summary,
        report_directory=str(output))
    durable_json(output / 'report.json', report)
    if emit:
        print(json.dumps(report, ensure_ascii=False, indent=2), flush=True)
    return report


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--plan-directory', type=Path, required=True)
    args = parser.parse_args()
    try:
        diagnose(args.plan_directory)
        return 0
    except Exception as exc:
        print(json.dumps(dict(
            status='HIKYUU_DAILY_METADATA_DIAGNOSIS_STOPPED_NO_DATABASE_WRITES',
            production_writes=False, error=str(exc)),
            ensure_ascii=False, indent=2), flush=True)
        return 1


if __name__ == '__main__':
    raise SystemExit(main())
