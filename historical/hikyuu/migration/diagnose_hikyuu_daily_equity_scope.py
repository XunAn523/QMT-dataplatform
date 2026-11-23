"""Identify QMT daily identities outside the accepted Hikyuu equity scope."""
import argparse
from collections import Counter
from pathlib import Path
import tempfile

from import_first_daily_batch import durable_json
from hikyuu_daily_incremental import (
    CONTROL, accepted_daily_dates, auth_and_db, enabled_periods, load_registry,
    outside_equity_scope)


def diagnose(through=None, emit=True):
    root = CONTROL / 'scope_diagnosis'
    root.mkdir(parents=True, exist_ok=True)
    output = Path(tempfile.mkdtemp(prefix='run_', dir=root)).resolve()
    report = dict(status='STARTED_NO_WRITES', production_writes=False,
                  report_directory=str(output))
    durable_json(output / 'report.json', report)
    try:
        _, db = auth_and_db()
        dates = accepted_daily_dates(db, through)
        observations = Counter()
        identities = {}
        for period in enabled_periods(load_registry()):
            for day in dates:
                result = outside_equity_scope(db, period, day)
                observations[period['name']] += result['total']
                for item in result['examples']:
                    key = (item['market'], item['code'], item['classification'])
                    identities.setdefault(key, dict(
                        market=item['market'], code=item['code'],
                        classification=item['classification'], name=item['name'],
                        first_period=period['name'], first_day=day))
        examples = sorted(identities.values(),
                          key=lambda row: (row['market'], row['code']))[:3]
        report.update(
            status='HIKYUU_DAILY_EQUITY_SCOPE_DIAGNOSED_NO_WRITES',
            accepted_dates=dates,
            outside_observations_by_period=dict(observations),
            outside_identity_examples=examples)
        return report
    except Exception as exc:
        report.update(status='HIKYUU_DAILY_EQUITY_SCOPE_DIAGNOSIS_STOPPED_NO_WRITES',
                      error=str(exc))
        return report
    finally:
        durable_json(output / 'report.json', report)
        if emit:
            print_json = {name: report[name] for name in (
                'status', 'production_writes', 'accepted_dates',
                'outside_observations_by_period', 'outside_identity_examples',
                'report_directory', 'error') if name in report}
            import json
            print(json.dumps(print_json, ensure_ascii=False, indent=2), flush=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--through')
    args = parser.parse_args()
    report = diagnose(args.through)
    return 0 if report['status'].endswith('DIAGNOSED_NO_WRITES') else 1


if __name__ == '__main__':
    raise SystemExit(main())
