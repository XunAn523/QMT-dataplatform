"""Read verified stock additions for a later market-data supplement."""
import json
from pathlib import Path

from hikyuu_daily_stock_discovery import registry_hash, validate_registry
from sync_hikyuu_daily_stock_metadata import FIELDS, load_plan, stock_state


def _json_file(path):
    path = Path(path)
    if path.is_symlink() or not path.is_file() or path.stat().st_size > 2 * 1024 * 1024:
        raise ValueError('Invalid reference evidence file')
    value = json.loads(path.read_text(encoding='utf-8'))
    if not isinstance(value, dict):
        raise ValueError('Invalid reference evidence object')
    return value


def _contained(path, root):
    path, root = Path(path), Path(root)
    if not path.is_absolute() or not root.is_absolute() or root.is_symlink():
        raise ValueError('Reference evidence path is invalid')
    resolved_root = root.resolve(strict=True)
    resolved = path.resolve(strict=True)
    if (root != resolved_root or path != resolved or not resolved.is_relative_to(resolved_root)
            or resolved == resolved_root):
        raise ValueError('Reference evidence is outside its expected directory')
    current = path
    while current != root:
        if current.is_symlink():
            raise ValueError('Reference evidence contains a symlink')
        current = current.parent
    return resolved


def verified_additions(control, report_directory, db):
    control = Path(control).resolve(strict=True)
    directory = _contained(report_directory, control / 'stock-discovery')
    report = _json_file(directory / 'report.json')
    evidence = _json_file(directory / 'discovery.json')
    if (report.get('status') != 'STOCK_DISCOVERY_VERIFIED'
            or report.get('report_directory') != str(directory)):
        raise ValueError('Stock discovery is not verified')
    registry = evidence.get('registry')
    if not isinstance(registry, dict) or not isinstance(registry.get('entries'), list):
        raise ValueError('Stock discovery evidence is incomplete')
    if not registry['entries']:
        if report.get('candidates') != 0:
            raise ValueError('Empty stock discovery count differs')
        return []
    validate_registry(registry)
    if report.get('candidates') != len(registry['entries']):
        raise ValueError('Stock discovery count differs')
    plan_dir = _contained(report['plan_directory'], control / 'stock-metadata-plans')
    _json_file(plan_dir / 'plan.json')
    _json_file(plan_dir / 'report.json')
    plan, receipt = load_plan(plan_dir)
    approvals = [{field: row[field] for field in FIELDS} for row in registry['entries']]
    if (plan.get('automatic_registry') != registry or plan.get('approvals') != approvals
            or plan.get('approvals_sha256') != registry_hash(registry)
            or plan.get('source_policy') not in ('HIKYUU_OFFICIAL_TDX', 'TDX_ROUND2_NATIVE_BARS_V1')):
        raise ValueError('Stock discovery and approved plan differ')
    publication = _contained(report['publication_directory'], control / 'stock-metadata-publishes')
    published = _json_file(publication / 'report.json')
    if (published.get('status') not in ('HIKYUU_DAILY_STOCK_METADATA_PUBLISHED_AND_EXACTLY_VERIFIED',
                                        'HIKYUU_DAILY_STOCK_METADATA_ALREADY_EXACT_NO_WRITES')
            or published.get('plan_sha256') != receipt['plan_sha256']
            or published.get('report_directory') != str(publication)):
        raise ValueError('Stock publication is not verified')
    inserted = published.get('inserted_rows')
    if (type(inserted) is not int or not 0 <= inserted <= len(approvals)
            or report.get('inserted_rows') != inserted):
        raise ValueError('Stock publication count differs')
    if inserted:
        marker = control / 'stock-metadata-attempts' / (registry_hash(registry) + '.json')
        if marker.is_symlink() or not marker.is_file():
            raise ValueError('Stock publication marker is missing')
        value = _json_file(marker)
        if (value.get('status') != 'INSERT_SQL_VERIFIED'
                or value.get('approvals_sha256') != registry_hash(registry)):
            raise ValueError('Stock publication marker is unresolved')
    states = stock_state(db, approvals)
    if len(states) != len(approvals) or any(row.get('state') != 'EXACT' for row in states):
        raise ValueError('Stock directory differs from verified additions')
    return approvals


def verified_existing_observations(control, report_directory, db):
    """Validate a no-write discovery for audit only; never authorize admission."""
    control=Path(control).resolve(strict=True)
    directory=_contained(report_directory,control/'stock-discovery')
    report=_json_file(directory/'report.json')
    evidence=_json_file(directory/'discovery.json')
    if (report.get('status')!='STOCK_DISCOVERY_VERIFIED' or report.get('report_directory')!=str(directory)
            or report.get('production_writes') is not False or report.get('inserted_rows')!=0
            or report.get('publication_directory')):
        raise ValueError('Discovery is not an unmodified observation')
    registry=evidence.get('registry')
    if not isinstance(registry,dict) or not isinstance(registry.get('entries'),list):
        raise ValueError('Stock discovery evidence is incomplete')
    validate_registry(registry)
    if report.get('candidates')!=len(registry['entries']): raise ValueError('Stock discovery count differs')
    plan_dir=_contained(report['plan_directory'],control/'stock-metadata-plans')
    _json_file(plan_dir/'plan.json'); _json_file(plan_dir/'report.json')
    plan,_=load_plan(plan_dir)
    approvals=[{field:row[field] for field in FIELDS} for row in registry['entries']]
    if (plan.get('automatic_registry')!=registry or plan.get('approvals')!=approvals
            or plan.get('approvals_sha256')!=registry_hash(registry)
            or plan.get('source_policy') not in ('HIKYUU_OFFICIAL_TDX','TDX_ROUND2_NATIVE_BARS_V1')):
        raise ValueError('Stock discovery and approved plan differ')
    states=stock_state(db,approvals)
    if len(states)!=len(approvals) or any(row.get('state')!='EXACT' for row in states):
        raise ValueError('Observed stock directory does not match')
    return approvals
