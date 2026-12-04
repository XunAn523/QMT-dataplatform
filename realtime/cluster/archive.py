"""Version-pinned Ceph RGW Parquet objects and PostgreSQL range manifests."""

from dataclasses import dataclass
from io import BytesIO
import json
from datetime import date

import boto3
from botocore.config import Config
from botocore.exceptions import BotoCoreError, ClientError
import pyarrow as pa
import pyarrow.parquet as pq

from realtime.fit_archive.local import PARQUET_SCHEMA
from realtime.async_storage.files import arrow_rows
from realtime.fit_archive.records import batch_identity, encode, identifier, sha
from .coordination import Unavailable
from .wire import Conflict, hash_id

OBJECT_BYTES = 32 * 1024 * 1024
_COLUMNS = ("batch_id", "run", "shard", "trading_day", "profile", "engine", "scope",
            "first_seq", "last_seq", "row_count", "rows_sha256", "object_sha256",
            "object_size", "object_key", "version_id", "storage_policy")
_FIELDS = ",".join(_COLUMNS)


@dataclass(frozen=True)
class Manifest:
    batch_id: str
    run: str
    shard: str
    trading_day: date | str
    profile: str
    engine: str
    scope: str
    first_seq: int
    last_seq: int
    row_count: int
    rows_sha256: str
    object_sha256: str
    object_size: int
    object_key: str
    version_id: str
    storage_policy: str

    def batch(self):
        return dict(id=self.batch_id, first=self.first_seq, last=self.last_seq, digest=self.rows_sha256)

    def logical(self):
        return (self.batch_id, self.run, self.shard, str(self.trading_day), self.profile, self.engine,
                self.scope, self.first_seq, self.last_seq, self.row_count, self.rows_sha256)


class Rgw:
    def __init__(self, endpoint, bucket, policy, verify_policy, *, client=None):
        self.bucket = identifier(bucket)
        self.policy = identifier(policy)
        self.verify_policy = verify_policy
        self.client = client or boto3.client(
            "s3", endpoint_url=endpoint, config=Config(signature_version="s3v4", connect_timeout=3,
                read_timeout=12, retries={"total_max_attempts": 1},
                request_checksum_calculation="when_required", response_checksum_validation="when_required",
                s3={"addressing_style": "path"}))

    def publish(self, filename, content):
        checksum = sha(content)
        key = f"fit/v1/{hash_id(filename)}/{checksum}.parquet"
        if not 0 < len(content) <= OBJECT_BYTES or not self.verify_policy():
            raise Unavailable("object storage durability policy unconfirmed")
        try:
            if self.client.get_bucket_versioning(Bucket=self.bucket).get("Status") != "Enabled":
                raise Unavailable("versioned RGW bucket required")
            result = self.client.put_object(Bucket=self.bucket, Key=key, Body=content,
                                            ContentType="application/vnd.apache.parquet")
            version = result.get("VersionId")
            if not version or version == "null":
                raise Unavailable("object PUT returned no immutable version")
            self.read(key, version, checksum, len(content))
            if not self.verify_policy():
                raise Unavailable("object storage durability policy changed during publication")
            return key, version
        except (BotoCoreError, ClientError) as exc:
            raise Unavailable("RGW object publication unconfirmed") from exc

    def read(self, key, version, expected, size):
        if not 0 < size <= OBJECT_BYTES or not version or version == "null":
            raise Conflict("invalid registered object metadata")
        try:
            result = self.client.get_object(Bucket=self.bucket, Key=key, VersionId=version)
            with result["Body"] as body:
                if result.get("VersionId") != version or result["ContentLength"] != size:
                    raise Conflict("registered object version or size differs")
                content = bytearray()
                while chunk := body.read(min(1024 * 1024, size + 1 - len(content))):
                    content.extend(chunk)
                    if len(content) > size:
                        raise Conflict("registered object length exceeded")
                if len(content) != size or sha(content) != expected:
                    raise Conflict("registered object SHA-256 differs")
                return bytes(content)
        except (BotoCoreError, ClientError) as exc:
            raise Unavailable("registered RGW object cannot be read") from exc


class SharedArchive:
    def __init__(self, store, objects):
        self.store = store
        self.objects = objects

    @staticmethod
    def _manifest(db, batch_id):
        row = db.execute(f"SELECT {_FIELDS} FROM qmt_cluster.manifest WHERE batch_id=%s",
                         (hash_id(batch_id),)).fetchone()
        return Manifest(*row) if row else None

    def lookup(self, batch_id):
        with self.store.transaction(write=False) as db:
            return self._manifest(db, batch_id)

    def publish(self, term, rows, *, confirm=None):
        encoded = encode(rows)
        meta = rows[0]["stream"]
        if meta["profile"] != term.profile:
            raise Conflict("archive batch profile differs from active route")
        first, last = rows[0]["seq"], rows[-1]["end"]
        batch_id = batch_identity(meta, first, last)
        logical = (batch_id, meta["run"], meta["shard"], meta["day"], term.profile, meta["engine"],
                   term.scope, first, last, len(rows), sha(encoded))
        self.store.authority.require(term)
        existing = self.lookup(batch_id)
        if existing:
            if existing.logical() != logical:
                raise Conflict("registered batch has different logical content")
            self.read(existing)
            with self.store.guard(term) as db:
                # Reconfirm the existing row even after an ambiguous local COMMIT.
                db.execute("UPDATE qmt_cluster.manifest SET object_size=object_size WHERE batch_id=%s", (batch_id,))
                if confirm is not None:
                    confirm(db)
            return existing

        output = BytesIO()
        pq.write_table(pa.Table.from_pylist(arrow_rows(rows), schema=PARQUET_SCHEMA),
                       output, compression="zstd")
        content = output.getvalue()
        key, version = self.objects.publish(batch_id, content)
        with self.store.guard(term) as db:
            db.execute("SELECT pg_advisory_xact_lock(hashtextextended(%s,1))",
                       (f"{meta['run']}:{meta['shard']}",))
            existing = self._manifest(db, batch_id)
            if existing:
                if existing.logical() != logical:
                    raise Conflict("concurrent batch has different logical content")
                self.read(existing)
                db.execute("UPDATE qmt_cluster.manifest SET object_size=object_size WHERE batch_id=%s", (batch_id,))
                if confirm is not None:
                    confirm(db)
                return existing
            present = db.execute("SELECT max(last_seq),min(scope),min(profile),min(engine),min(trading_day) "
                                 "FROM qmt_cluster.manifest WHERE run=%s AND shard=%s",
                                 (meta["run"], meta["shard"])).fetchone()
            if first != (present[0] or 0) + 1:
                raise Conflict("manifest range must follow the committed contiguous prefix")
            if present[0] and (*present[1:4], present[4].isoformat()) != (
                    term.scope, term.profile, meta["engine"], meta["day"]):
                raise Conflict("archive stream metadata cannot change within a run and shard")
            item = Manifest(*logical, sha(content), len(content), key, version, self.objects.policy)
            fields = tuple(getattr(item, column) for column in _COLUMNS)
            db.execute(f"INSERT INTO qmt_cluster.manifest ({_FIELDS},owner_epoch) "
                       f"VALUES ({','.join(['%s'] * (len(fields) + 1))})", (*fields, term.epoch))
            if confirm is not None:
                confirm(db)
        return item

    def read(self, manifest):
        if manifest.storage_policy != self.objects.policy:
            raise Conflict("registered storage policy differs from this object endpoint")
        content = self.objects.read(manifest.object_key, manifest.version_id,
                                    manifest.object_sha256, manifest.object_size)
        try:
            with pq.ParquetFile(BytesIO(content)) as parquet:
                if (not parquet.schema_arrow.equals(PARQUET_SCHEMA, check_metadata=True)
                        or parquet.metadata.num_rows != manifest.row_count):
                    raise Conflict("registered Parquet schema or row count differs")
                columns = parquet.read().to_pylist()
            rows = [json.loads(row["payload"]) for row in columns]
            meta = rows[0]["stream"]
            if (arrow_rows(rows) != columns or sha(encode(rows)) != manifest.rows_sha256
                    or (rows[0]["seq"], rows[-1]["end"]) != (manifest.first_seq, manifest.last_seq)
                    or batch_identity(meta, manifest.first_seq, manifest.last_seq) != manifest.batch_id
                    or (meta["run"], meta["shard"], meta["day"], meta["profile"], meta["engine"])
                    != (manifest.run, manifest.shard, str(manifest.trading_day), manifest.profile, manifest.engine)):
                raise Conflict("registered Parquet does not match logical manifest")
            return rows
        except (ValueError, KeyError, TypeError, IndexError, OSError) as exc:
            raise Conflict("registered Parquet is malformed") from exc
