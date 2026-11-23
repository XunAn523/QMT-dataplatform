"""One finite backfill batch. Default read-only preflight; --execute publishes one batch."""
import argparse
import json
import os
from pathlib import Path

from .backfill_current_state_adapter import (
    BackfillCurrentStateAdapter, BackfillClickHouseTransport, BackfillScope, DailyWorkPending,
)
from .clickhouse_daily_adapter import SingleWriterBusy, SingleWriterGuard
from .daily_clickhouse_import_cli import config_from_environment, check_clickhouse_health
from ..contracts.common import PERIODS, atomic_json, read_json, sha256_file
from ..prototypes.backfill.PROTOTYPE_holdings_probe import FIXED_START_DATE, LISTED_DATES


def run_one(delivery, scope, environ, *, execute=False, receipt_root,
            transport_factory=BackfillClickHouseTransport, backend=None, health=check_clickhouse_health,
            cleanup_intermediates=False, allow_empty_scope_older_acquisition=False, source_quality_review=None,
            frozen_plan=None, priority_check=None):
    delivery = Path(delivery)
    if delivery.is_symlink() or '.partial' in delivery.name:
        raise ValueError('final sealed delivery required')
    if any(p.is_symlink() or not p.is_file() for p in delivery.iterdir()):
        raise ValueError('delivery must contain regular files only')
    listed_dates = LISTED_DATES
    if frozen_plan is not None:
        from ..collection.backfill_flow_state import validate_plan, contains_task
        listed_dates = validate_plan(frozen_plan)['listed_dates']
        if any(not contains_task(frozen_plan, {'date': scope.trade_date, 'symbol': s}) for s in scope.symbols):
            raise ValueError('outside frozen stream plan')
    if any(s not in listed_dates or scope.trade_date < max(FIXED_START_DATE, listed_dates[s])
           or scope.trade_date > '20260904' for s in scope.symbols):
        raise ValueError('outside frozen acceptance scope')
    config = config_from_environment(environ)
    daily_queue = Path(environ['QMT_DAILY_LINUX_QUEUE_FILE'])
    daily_incoming = Path(environ['QMT_DAILY_LINUX_INCOMING_ROOT'])
    if delivery.resolve().parent == daily_incoming.resolve():
        raise ValueError('backfill cannot use DAILY incoming directory')
    transport = transport_factory(config)
    try:
        health(transport, config)
        adapter = BackfillCurrentStateAdapter(
            config, transport, scope=scope, daily_queue_path=daily_queue,
            daily_incoming_root=daily_incoming,
            allow_empty_scope_older_acquisition=allow_empty_scope_older_acquisition,
            source_quality_review=source_quality_review,
            daily_writer_lock_path=Path(environ['QMT_DAILY_CLICKHOUSE_LOCK_PATH']), backend=backend)
        adapter.priority_check = priority_check
        if priority_check is not None and not adapter.journal_path.exists():
            adapter.ensure_daily_idle()
        # Pin the exact manifest approved by this one invocation.
        plan, loaded = adapter.safety_preflight(delivery)
        if not execute:
            return {'status':'PREFLIGHT_PASS','scope':scope.evidence(),'plan':plan}
        manifest_sha = loaded[0]['manifest_sha256']
        publication = None
        if plan['run_classification'] != 'ALREADY_PUBLISHED':
            publication = adapter.execute(
                delivery, approved_manifest_sha256=manifest_sha,
                require_new_run=plan['run_classification']=='NEW_RUN',
                validated_delivery=loaded)
            if publication.state != 'PUBLISHED' or not publication.ack_eligible:
                raise ValueError('backfill execution did not reach PUBLISHED')
        # DAILY may arrive while the current atomic backfill publication holds
        # the writer lock. Yield before reacquiring it for the evidence audit.
        adapter.ensure_daily_idle()
        if publication is None:
            # A crash after PUBLISHED but before its receipt has no trusted
            # in-process reconcile evidence, so recovery retains the full audit.
            audit = adapter.audit(delivery)
        else:
            # Execution already compared source -> candidate and candidate ->
            # live exactly. Match DAILY by verifying that persisted PUBLISHED
            # metadata still carries that exact reconciliation evidence.
            audit = adapter.lightweight_audit(
                delivery, publication.reconciliation,
                validated_delivery=loaded)
        if audit.get('status') != 'PASS' or not audit.get('ack_eligible'):
            raise ValueError('backfill post-publication audit failed')
        run_id = loaded[1]['run_id']
        if Path(run_id).name != run_id or '/' in run_id or '\\' in run_id:
            raise ValueError('unsafe receipt run id')
        receipt = {'status':'BACKFILL_VERIFIED','run_id':run_id,'manifest_sha256':manifest_sha,
                   'scope':scope.evidence(),'audit':audit}
        path = Path(receipt_root) / (run_id + '.json')
        if cleanup_intermediates:
            payload = getattr(adapter,'_publication',None)
            if payload:
                receipt['cleanup_partitions'] = payload['partitions']
            elif path.exists():
                previous = read_json(path)
                if previous['manifest_sha256'] != manifest_sha or previous['scope'] != scope.evidence():
                    raise ValueError('cleanup receipt identity mismatch')
                receipt['cleanup_partitions'] = previous.get('cleanup_partitions',[])
        receipt = json.loads(json.dumps(receipt, default=lambda value: value.isoformat()))
        atomic_json(path, receipt)
        if cleanup_intermediates:
            from .backfill_cleanup import cleanup_verified
            with SingleWriterGuard(config.single_writer_lock_path):
                adapter.ensure_daily_idle()
                receipt['cleaned_intermediate_count'] = cleanup_verified(adapter,read_json(path))
            atomic_json(path,receipt)
        return {**receipt, 'receipt_path':str(path), 'receipt_sha256':sha256_file(path)}
    except (DailyWorkPending, SingleWriterBusy) as exc:
        return {'status':'WAITING_FOR_DAILY','reason':str(exc)}
    finally:
        close = getattr(transport,'close',None)
        if close:
            close()


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--delivery',type=Path,required=True)
    parser.add_argument('--target-date',required=True)
    parser.add_argument('--symbols',nargs='+',required=True)
    parser.add_argument('--periods', nargs='+', choices=PERIODS, default=list(PERIODS))
    parser.add_argument('--receipt-root',type=Path,required=True)
    parser.add_argument('--execute',action='store_true')
    args = parser.parse_args(argv)
    try:
        result = run_one(args.delivery, BackfillScope(args.target_date,tuple(args.symbols),
                                                      tuple(args.periods)),
                         os.environ, execute=args.execute, receipt_root=args.receipt_root)
        print(json.dumps(result,ensure_ascii=False,default=str))
    except Exception as exc:
        message = str(exc)
        password = os.environ.get('CLICKHOUSE_PASSWORD')
        if password:
            message = message.replace(password,'[REDACTED]')
        print(json.dumps({'status':'REQUIRES_REVIEW','error':message},ensure_ascii=False))
        return 1
    return 0


if __name__ == '__main__':
    raise SystemExit(main())
