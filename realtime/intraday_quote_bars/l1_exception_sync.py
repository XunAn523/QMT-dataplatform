"""Idempotent candidate sync of retained L1 loss incidents to ClickHouse.

The backend must verify complete returned rows and the caller must run this
away from SDK callbacks. Sync acknowledgement never removes local incidents.
"""
from dataclasses import asdict, dataclass
from datetime import datetime
from hashlib import sha256
import json
import re
from zoneinfo import ZoneInfo

from realtime.intraday_quote_bars.l1_loss_spool import LossIncident


class ExceptionSyncError(ValueError):
    pass


@dataclass(frozen=True, slots=True)
class SyncResult:
    confirmed: int
    conflict: int
    uncertain: int
    changed: int


def exception_row(incident: LossIncident, *, source_identity: tuple[str, int]) -> dict:
    if (not isinstance(incident, LossIncident) or incident.state not in {'PLANNED', 'APPLIED'}
            or not isinstance(source_identity, tuple) or len(source_identity) != 2
            or not isinstance(source_identity[0], str) or not source_identity[0]
            or type(source_identity[1]) is not int or source_identity[1] <= 0
            or type(incident.recorded_at_utc_ns) is not int or not 0 < incident.recorded_at_utc_ns < 2**64):
        raise ExceptionSyncError('invalid exception identity')
    body = {'session_id': source_identity[0], 'generation': source_identity[1], 'loss': asdict(incident.loss)}
    encoded = json.dumps(body, sort_keys=True, separators=(',', ':'), ensure_ascii=True)
    if sha256(encoded.encode()).hexdigest() != incident.incident_id:
        raise ExceptionSyncError('exception identity does not match source or payload')
    try:
        day = datetime.fromtimestamp(incident.loss.minute * 60, ZoneInfo('Asia/Shanghai')).date().isoformat()
    except (OverflowError, ValueError, OSError) as exc:
        raise ExceptionSyncError('invalid exception time') from exc
    row = dict(incident_id=incident.incident_id, trading_date=day,
               recorded_at_utc_ns=incident.recorded_at_utc_ns, incident_state=incident.state,
               symbol=incident.loss.symbol, code=incident.loss.reason, details=encoded,
               reviewed=0, reviewer='', reviewed_at_utc_ns=None)
    canonical = json.dumps(row, sort_keys=True, separators=(',', ':'), ensure_ascii=True).encode()
    row['content_sha256'] = sha256(canonical).hexdigest()
    return row


class L1ExceptionSynchronizer:
    def __init__(self, spool, backend):
        if (not callable(getattr(spool, 'unsynced', None)) or not callable(getattr(spool, 'mark_synced', None))
                or not callable(getattr(backend, 'read_hashes', None))
                or not callable(getattr(backend, 'insert_exception', None))):
            raise ExceptionSyncError('invalid exception sync components')
        self._spool, self._backend = spool, backend

    def run_once(self, *, limit: int) -> SyncResult:
        incidents = self._spool.unsynced(limit=limit)
        counts = {'confirmed': 0, 'conflict': 0, 'uncertain': 0, 'changed': 0}
        for incident in incidents:
            try:
                row = exception_row(incident, source_identity=self._spool.source_identity)
                key = {name: row[name] for name in ('trading_date', 'incident_id', 'incident_state')}
                hashes = self._read(key)
                if not hashes:
                    if self._backend.insert_exception(row) is not True:
                        counts['uncertain'] += 1
                        continue
                    hashes = self._read(key)
                if not hashes:
                    counts['uncertain'] += 1
                elif hashes != {row['content_sha256']}:
                    counts['conflict'] += 1
                elif self._spool.mark_synced(incident.incident_id, expected_state=incident.state):
                    counts['confirmed'] += 1
                else:
                    counts['changed'] += 1
            except Exception:
                counts['uncertain'] += 1
        return SyncResult(**counts)

    def _read(self, key):
        values = self._backend.read_hashes(key)
        if (not isinstance(values, (tuple, list)) or len(values) > 2
                or any(not isinstance(value, str) or not re.fullmatch(r'[0-9a-f]{64}', value) for value in values)):
            raise ExceptionSyncError('invalid exception readback')
        return set(values)
