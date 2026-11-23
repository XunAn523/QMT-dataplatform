"""Opt-in backfill publication; not wired into the DAILY worker.

One sealed date, explicit symbols and one or more complete periods. The caller must use the
existing DAILY database, lock and queue; no separate writer lock is permitted.
"""
from dataclasses import dataclass
from datetime import datetime
from pathlib import Path
from .clickhouse_daily_adapter import (
    HttpxClickHouseTransport, ReconcileError, RAW_READ_SYMBOL_BATCH_SIZE,
    _merge_signature_diff, _sorted_expected_signatures,
)
from .current_state_adapter import CurrentStateDailyAdapter
from .clickhouse_daily_adapter import RunIdentityConflict
from .linux_daily_inbox_cli import load_queue, discover_sealed_deliveries
from ..contracts.common import ADJUSTMENTS, PERIODS, read_json
from ..contracts.daily_ack import canonical_sha256
from ..delivery.delivery_v2 import validate_delivery_v3
from ..contracts.source_quality_review import validate_review, mark_reviewed_row
from copy import deepcopy
from contextlib import ExitStack
import heapq
from ..contracts.common import sha256_file


class DailyWorkPending(RuntimeError):
    """Retry later without marking a backfill delivery as failed."""


@dataclass(frozen=True)
class BackfillScope:
    trade_date: str
    symbols: tuple[str, ...]
    periods: tuple[str, ...] = PERIODS

    def __post_init__(self):
        datetime.strptime(self.trade_date, "%Y%m%d")
        if not self.symbols or len(set(self.symbols)) != len(self.symbols):
            raise ValueError("backfill scope requires distinct explicit symbols")
        if any(not isinstance(s, str) or not s for s in self.symbols):
            raise ValueError("invalid scope symbol")
        if (not self.periods or self.periods != tuple(
                period for period in PERIODS if period in self.periods)):
            raise ValueError("invalid scope periods")

    def evidence(self):
        return {"trade_date": self.trade_date, "symbols": sorted(self.symbols),
                "periods": list(self.periods), "adjustments": ["none", "qfq", "hfq"]}


class BackfillClickHouseTransport(HttpxClickHouseTransport):
    SCOPED_SYMBOL_BATCH_SIZE = RAW_READ_SYMBOL_BATCH_SIZE

    def scoped_current_signature_diff(self, tables, target_date, expected_path, symbols):
        # Streaming fallback is already supported on the deployed server.
        # Restrict actual rows by the sealed scope, never by returned row keys.
        if not symbols:
            raise ValueError('scoped reconciliation needs explicit symbols')
        with ExitStack() as streams:
            actual = []
            for offset in range(0, len(symbols), self.SCOPED_SYMBOL_BATCH_SIZE):
                chunk = symbols[offset:offset + self.SCOPED_SYMBOL_BATCH_SIZE]
                iterator = self._iter_actual_signatures(
                    tables, "", target_date=target_date, symbols=chunk)
                streams.callback(iterator.close)
                actual.append(iterator)
            return _merge_signature_diff(
                _sorted_expected_signatures(expected_path), heapq.merge(*actual),
            )


class BackfillCurrentStateAdapter(CurrentStateDailyAdapter):
    def __init__(self, config, transport, *, scope, daily_queue_path,
                 daily_writer_lock_path, daily_incoming_root=None, allow_empty_scope_older_acquisition=False,
                 source_quality_review=None, **kwargs):
        super().__init__(config, transport, **kwargs)
        if config.single_writer_lock_path.resolve() != Path(daily_writer_lock_path).resolve():
            raise ValueError("backfill must share the DAILY writer lock")
        if config.database != "qmt_history_dev":
            raise ValueError("backfill must use the existing DAILY database")
        self.scope = scope
        self.source_quality_review = deepcopy(source_quality_review)
        self.allow_empty_scope_older_acquisition = allow_empty_scope_older_acquisition
        self.daily_queue_path = Path(daily_queue_path)
        self.daily_incoming_root = Path(daily_incoming_root) if daily_incoming_root is not None else None

    def _daily_publication_pending(self):
        """Recognize a valid DAILY journal so stream backfill can wait and retry."""
        if not self.journal_path.exists():
            return False
        try:
            journal = read_json(self.journal_path)
        except FileNotFoundError:
            return False
        payload = journal.get("payload", {})
        return (journal.get("sha256") == canonical_sha256(payload)
                and payload.get("manifest", {}).get("task_kind") != "BACKFILL")

    def _preflight_loaded(self, delivery_dir, validation, manifest, universe, *, plan_routes):
        if self._daily_publication_pending():
            raise DailyWorkPending("DAILY partition publication pending; backfill deferred")
        try:
            return super()._preflight_loaded(
                delivery_dir, validation, manifest, universe, plan_routes=plan_routes)
        except ReconcileError as exc:
            if str(exc) == "another partition publication is pending; operator review required":
                if self._daily_publication_pending() or not self.journal_path.exists():
                    raise DailyWorkPending(
                        "DAILY partition publication changed; backfill deferred"
                    ) from exc
            raise

    def _check_scope(self, manifest, universe):
        if manifest.get("task_kind") != "BACKFILL" or universe.get("source") != "backfill":
            raise ReconcileError("explicit BACKFILL delivery and universe required")
        if manifest["target_trade_date"] != self.scope.trade_date:
            raise ReconcileError("delivery date differs from frozen backfill scope")
        if sorted(universe["symbols"]) != sorted(self.scope.symbols):
            raise ReconcileError("sealed universe differs from frozen backfill scope")
        expected = [period + '/' + adjustment for period in self.scope.periods
                    for adjustment in ADJUSTMENTS]
        if manifest.get('expected_routes') != expected:
            raise ReconcileError("delivery periods differ from frozen backfill scope")

    def _check_acquisition_watermark(self, manifest):
        try:
            return super()._check_acquisition_watermark(manifest)
        except RunIdentityConflict:
            if not self.allow_empty_scope_older_acquisition:
                raise
            # Called inside the existing writer lock, before staging any rows.
            for period in self.scope.periods:
                for offset in range(0, len(self.scope.symbols),
                                    BackfillClickHouseTransport.SCOPED_SYMBOL_BATCH_SIZE):
                    rows = self.transport.query_rows(
                        '/* qmt:empty-backfill-scope */ SELECT count() AS n FROM '+self._raw_table(period)+
                        ' WHERE trade_date={target:Date} AND symbol IN {symbols:Array(String)} FORMAT JSONEachRow',
                        {'target':datetime.strptime(self.scope.trade_date,'%Y%m%d').date().isoformat(),
                         'symbols':list(self.scope.symbols[offset:offset +
                            BackfillClickHouseTransport.SCOPED_SYMBOL_BATCH_SIZE])})
                    if len(rows)!=1 or int(rows[0]['n'])!=0:
                        raise RunIdentityConflict('older acquisition requires completely empty backfill scope')

    def _load_delivery(self, delivery_dir):
        root = Path(delivery_dir)
        loaded = (validate_delivery_v3(root, backend=self.backend, expected_task_kind="BACKFILL"),
                  read_json(root / "manifest.json"), read_json(root / "universe.json"))
        self._check_scope(loaded[1], loaded[2])
        validate_review(self.source_quality_review, loaded[1], sorted(self.scope.symbols),
                        sha256_file(root/'manifest.json'))
        return loaded

    def _verify_prevalidated_delivery(self, root, validation, manifest, universe):
        self._check_scope(manifest, universe)
        validate_review(self.source_quality_review, manifest, sorted(self.scope.symbols),
                        sha256_file(Path(root)/'manifest.json'))
        return super()._verify_prevalidated_delivery(root, validation, manifest, universe)

    def _decide_raw_row(self, draft, matching, manifest):
        if self.source_quality_review is not None:
            draft = mark_reviewed_row(draft)
        return super()._decide_raw_row(draft, matching, manifest)

    def _prepare_route_batches(self, batches, entry, stats):
        """Resolve BACKFILL source duplicates as current state: last file row wins."""
        rows = [row for batch in batches for row in batch]
        latest = {}
        for position, row in enumerate(rows):
            latest[(row.get("qmt_symbol"), row.get("qmt_index"))] = (
                position, row
            )
        current_rows = [row for _, row in sorted(latest.values())]
        overwritten = len(rows) - len(current_rows)
        expected = int(entry.get("duplicate_business_keys", 0))
        if overwritten != expected:
            raise ReconcileError("BACKFILL duplicate resolution differs from sealed evidence")
        stats["current_rows"] = len(current_rows)
        stats["overwritten_duplicate_rows"] = overwritten
        batch_size = self.config.insert_batch_rows
        return (
            current_rows[offset:offset + batch_size]
            for offset in range(0, len(current_rows), batch_size)
        )

    def execute(self, delivery_dir, **kwargs):
        # Validate the explicit scope even on an already-published/recovery path.
        loaded = kwargs.get("validated_delivery") or self._load_delivery(delivery_dir)
        self._check_scope(loaded[1], loaded[2])
        kwargs["validated_delivery"] = loaded
        return super().execute(delivery_dir, **kwargs)

    def _resume_publication(self, manifest, validation):
        # Called under the inherited writer lock, before ledger/raw mutations.
        if self._daily_publication_pending():
            raise DailyWorkPending("DAILY partition publication pending; backfill deferred")
        if self.journal_path.exists():
            payload = read_json(self.journal_path).get("payload", {})
            if payload.get('reconciliation', {}).get('source_quality_review') != self.source_quality_review:
                raise ReconcileError('pending publication quality admission differs')
            if payload.get("reconciliation", {}).get("backfill_scope") != self.scope.evidence():
                raise ReconcileError("pending publication belongs to another scope/writer")
            # Complete an interrupted publication before yielding to another run.
            return super()._resume_publication(manifest, validation)
        self.ensure_daily_idle()
        return super()._resume_publication(manifest, validation)

    def ensure_daily_idle(self):
        """Defer new backfill work whenever DAILY has arrived or is unresolved."""
        check = getattr(self, 'priority_check', None)
        if check is not None:
            check()
        if not self.daily_queue_path.is_file():
            raise DailyWorkPending("DAILY queue unavailable; backfill deferred")
        queue = load_queue(self.daily_queue_path)
        if self.daily_incoming_root is not None:
            if any(p.name.endswith('.partial') for p in self.daily_incoming_root.iterdir()):
                raise DailyWorkPending("DAILY transfer in progress; backfill deferred")
            if any(p.name not in queue['runs'] for p in discover_sealed_deliveries(self.daily_incoming_root)):
                raise DailyWorkPending("unqueued DAILY delivery arrived; backfill deferred")
        finished = {"ACK_PUBLISHED"}
        if any(not isinstance(r, dict) or r.get("status") not in finished
               for r in queue["runs"].values()):
            raise DailyWorkPending("DAILY has pending/review work; backfill deferred")

    def _writer_admission(self, stage):
        if stage in {'execute', 'preflight'} and self.journal_path.exists():
            if self._daily_publication_pending():
                raise DailyWorkPending("DAILY partition publication pending; backfill deferred")
            return  # Recovery must finish a partially published partition set.
        self.ensure_daily_idle()

    def _current_signature_diff(self, tables, target_date, expected_path, universe):
        if sorted(universe["symbols"]) != sorted(self.scope.symbols):
            raise ReconcileError("reconciliation scope changed")
        selected = [tables[PERIODS.index(period)] for period in self.scope.periods]
        return self.transport.scoped_current_signature_diff(
            selected, target_date, expected_path, self.scope.symbols)

    def _reconcile(self, manifest, validation, universe, expected_path, **kwargs):
        self._check_scope(manifest, universe)
        result = super()._reconcile(manifest, validation, universe, expected_path, **kwargs)
        result["backfill_scope"] = self.scope.evidence()
        result["source_row_count"] = int(manifest["row_count"])
        result["overwritten_duplicate_rows"] = int(
            manifest.get("duplicate_business_keys", 0)
        )
        if self.source_quality_review is not None:
            result['source_quality_review'] = deepcopy(self.source_quality_review)
        return result

    def _persist_publication(self, payload):
        payload["reconciliation"]["backfill_scope"] = self.scope.evidence()
        super()._persist_publication(payload)
