"""Server-owned PostgreSQL effect and archive ports, fenced in the write transaction."""

from contextlib import contextmanager
from datetime import date
from pathlib import Path
from threading import Event, Timer

import psycopg

from realtime.fit_archive.records import identifier
from .coordination import Unavailable
from .wire import Conflict, SYMBOL, hash_id, integer


class Postgres:
    def __init__(self, dsn, authority, *, synchronous_standbys, timeout_ms=5000):
        if not isinstance(synchronous_standbys, str) or not synchronous_standbys.strip():
            raise ValueError("explicit synchronous standby policy required")
        self.standbys = synchronous_standbys
        self.timeout_ms = integer(timeout_ms)
        self.dsn = dsn
        self.authority = authority

    def connect(self):
        return psycopg.connect(self.dsn, autocommit=True, connect_timeout=4)

    def migrate(self):
        with self.transaction() as db:
            db.execute(Path(__file__).with_name("schema.sql").read_text(encoding="utf-8"))

    @contextmanager
    def transaction(self, *, write=True):
        notices = []
        timed_out = Event()
        try:
            with self.connect() as db:
                db.add_notice_handler(lambda diagnostic: notices.append(diagnostic.sqlstate))

                def cancel_commit():
                    timed_out.set()
                    try:
                        db.cancel_safe(timeout=3)
                    except psycopg.Error:
                        pass

                timer = None
                try:
                    with db.transaction():
                        if write:
                            actual, fsync, recovery = db.execute(
                                "SELECT current_setting('synchronous_standby_names'), "
                                "current_setting('fsync'), pg_is_in_recovery()"
                            ).fetchone()
                            if actual != self.standbys or fsync != "on" or recovery:
                                raise Unavailable("PostgreSQL primary synchronous durability contract differs")
                            db.execute("SELECT set_config('synchronous_commit','remote_apply',true)")
                        db.execute("SELECT set_config('statement_timeout',%s,true)", (str(self.timeout_ms),))
                        yield db
                        if write:
                            # PostgreSQL can return COMMIT with a warning after canceling the
                            # synchronous waiter. Treat both the warning and client deadline as unknown.
                            timer = Timer(self.timeout_ms / 1000, cancel_commit)
                            timer.daemon = True
                            timer.start()
                finally:
                    if timer is not None:
                        timer.cancel()
                        timer.join()
                if timed_out.is_set() or "57014" in notices:
                    raise Unavailable("PostgreSQL replica acknowledgement is unknown")
        except psycopg.Error as exc:
            raise Unavailable("PostgreSQL transaction could not be confirmed") from exc

    @staticmethod
    def fields(term):
        return term.owner, term.epoch, term.route_epoch, term.source_epoch, term.profile, term.lease

    @staticmethod
    def lock_row(db, scope, *, exclusive):
        lock = "FOR UPDATE" if exclusive else "FOR SHARE"
        return db.execute(f"SELECT owner_name, owner_epoch, route_epoch, source_epoch, profile, lease "
                          f"FROM qmt_cluster.fences WHERE scope=%s {lock}", (scope,)).fetchone()

    def install_fence(self, term):
        fields = self.fields(term)
        with self.transaction() as db:
            db.execute("SELECT pg_advisory_xact_lock(hashtextextended(%s,0))", (term.scope,))
            current = self.lock_row(db, term.scope, exclusive=True)
            self.authority.require(term, "PREPARING")
            if current == fields:
                return
            if current and (current[1] >= term.epoch or current[2] > term.route_epoch
                            or current[3] > term.source_epoch):
                raise Conflict("PostgreSQL fence cannot regress or change within a term")
            db.execute("INSERT INTO qmt_cluster.fences VALUES (%s,%s,%s,%s,%s,%s,%s) "
                       "ON CONFLICT (scope) DO UPDATE SET (owner_name,owner_epoch,route_epoch,source_epoch,"
                       "profile,lease)=(excluded.owner_name,excluded.owner_epoch,excluded.route_epoch,"
                       "excluded.source_epoch,excluded.profile,excluded.lease)", (term.scope, *fields))

    def verify_installed(self, term):
        with self.transaction() as db:
            if self.lock_row(db, term.scope, exclusive=False) != self.fields(term):
                raise Conflict("PostgreSQL effect barrier has not been installed")
            # Force a fresh WAL commit. A read alone cannot re-confirm a previously ambiguous install.
            db.execute("UPDATE qmt_cluster.fences SET lease=lease WHERE scope=%s", (term.scope,))

    @contextmanager
    def guard(self, term, *, write=True):
        self.authority.require(term)
        with self.transaction(write=write) as db:
            if self.lock_row(db, term.scope, exclusive=write) != self.fields(term):
                raise Conflict("effect rejected by PostgreSQL owner/route/source fence")
            self.authority.require(term)
            yield db

    def note_wal(self, term, day, prefix, receipt_sha256):
        if date.fromisoformat(day).isoformat() != day:
            raise ValueError("canonical trading date required")
        args = (term.scope, day, term.source_epoch, integer(prefix))
        hash_id(receipt_sha256)
        with self.guard(term) as db:
            db.execute("INSERT INTO qmt_cluster.wal_receipts VALUES (%s,%s,%s,%s,%s) "
                       "ON CONFLICT DO NOTHING", (*args, receipt_sha256))
            current = db.execute("SELECT receipt_sha256 FROM qmt_cluster.wal_receipts WHERE "
                                 "(scope,trading_day,source_epoch,prefix)=(%s,%s,%s,%s)", args).fetchone()
            if current != (receipt_sha256,):
                raise Conflict("WAL prefix receipt content differs")
            # Same-key retry also waits for current synchronous durability.
            db.execute("UPDATE qmt_cluster.wal_receipts SET receipt_sha256=receipt_sha256 WHERE "
                       "(scope,trading_day,source_epoch,prefix)=(%s,%s,%s,%s)", args)

    def reserve(self, term, *, day, symbol, label_ns, periods, prefix, payload_sha256):
        if date.fromisoformat(day).isoformat() != day or not SYMBOL.fullmatch(symbol):
            raise ValueError("invalid L1 key")
        integer(label_ns, 0)
        integer(prefix)
        names = tuple(identifier(p) for p in periods)
        if not 1 <= len(names) <= 32 or len(set(names)) != len(names):
            raise ValueError("invalid L1 period group")
        hash_id(payload_sha256)
        with self.guard(term) as db:
            durable = db.execute("SELECT 1 FROM qmt_cluster.wal_receipts WHERE "
                                 "(scope,trading_day,source_epoch,prefix)=(%s,%s,%s,%s)",
                                 (term.scope, day, term.source_epoch, prefix)).fetchone()
            if durable is None:
                raise Conflict("L1 reserve requires a confirmed WAL prefix")
            result = []
            for name in names:
                inserted = db.execute("INSERT INTO qmt_cluster.l1_decisions VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s) "
                                      "ON CONFLICT DO NOTHING RETURNING 1",
                                      (day, symbol, name, label_ns, payload_sha256, term.scope,
                                       term.source_epoch, prefix, term.epoch)).fetchone()
                # Existing keys are used even when a previous commit or send had an unknown outcome.
                result.append(bool(inserted))
        return result


class PublicationGate:
    """Every gateway effect and cached public read passes the same per-scope barrier."""

    def __init__(self, store):
        self.store = store

    def deliver(self, term, effect):
        # The side effect must be bounded and executed here, never handed back to the worker.
        with self.store.guard(term, write=False):
            return effect()
