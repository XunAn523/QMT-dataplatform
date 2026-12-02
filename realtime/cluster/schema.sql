CREATE SCHEMA IF NOT EXISTS qmt_cluster;
CREATE TABLE IF NOT EXISTS qmt_cluster.fences (
    scope text PRIMARY KEY, owner_name text NOT NULL, owner_epoch bigint NOT NULL,
    route_epoch bigint NOT NULL, source_epoch bigint NOT NULL,
    profile text NOT NULL, lease bigint NOT NULL
);
CREATE TABLE IF NOT EXISTS qmt_cluster.wal_receipts (
    scope text NOT NULL, trading_day date NOT NULL, source_epoch bigint NOT NULL,
    prefix bigint NOT NULL, receipt_sha256 text NOT NULL,
    PRIMARY KEY (scope, trading_day, source_epoch, prefix)
);
CREATE TABLE IF NOT EXISTS qmt_cluster.l1_decisions (
    trading_day date NOT NULL, symbol text NOT NULL, period text NOT NULL,
    label_ns bigint NOT NULL, payload_sha256 text NOT NULL, scope text NOT NULL,
    source_epoch bigint NOT NULL, wal_prefix bigint NOT NULL, owner_epoch bigint NOT NULL,
    PRIMARY KEY (trading_day, symbol, period, label_ns),
    FOREIGN KEY (scope, trading_day, source_epoch, wal_prefix)
        REFERENCES qmt_cluster.wal_receipts(scope, trading_day, source_epoch, prefix)
);
CREATE TABLE IF NOT EXISTS qmt_cluster.manifest (
    batch_id text PRIMARY KEY, run text NOT NULL, shard text NOT NULL,
    trading_day date NOT NULL, profile text NOT NULL, engine text NOT NULL,
    scope text NOT NULL, owner_epoch bigint NOT NULL,
    first_seq bigint NOT NULL, last_seq bigint NOT NULL, row_count integer NOT NULL,
    rows_sha256 text NOT NULL, object_sha256 text NOT NULL, object_size bigint NOT NULL,
    object_key text NOT NULL, version_id text NOT NULL, storage_policy text NOT NULL,
    UNIQUE (run, shard, first_seq), CHECK (first_seq > 0 AND last_seq >= first_seq)
);
CREATE TABLE IF NOT EXISTS qmt_cluster.queryable (
    batch_id text NOT NULL REFERENCES qmt_cluster.manifest(batch_id),
    projection_sha256 text NOT NULL, replica_set text NOT NULL,
    PRIMARY KEY (batch_id, replica_set)
);

CREATE TABLE IF NOT EXISTS qmt_cluster.execution_log (
    scope text NOT NULL, source_epoch bigint NOT NULL, ordinal bigint NOT NULL,
    route_epoch bigint NOT NULL, profile text NOT NULL, next_offset bigint NOT NULL,
    wire bytea NOT NULL, wire_sha256 text NOT NULL, previous_sha256 text NOT NULL,
    result bytea NOT NULL, chain_sha256 text NOT NULL, lanes jsonb NOT NULL,
    owner_epoch bigint NOT NULL,
    PRIMARY KEY (scope, source_epoch, ordinal)
);
CREATE TABLE IF NOT EXISTS qmt_cluster.offline_result (
    job text NOT NULL, partition text NOT NULL, content bytea NOT NULL,
    content_sha256 text NOT NULL, PRIMARY KEY(job,partition)
);
