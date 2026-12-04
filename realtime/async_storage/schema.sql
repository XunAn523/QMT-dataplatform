-- AS2 implementation of the frozen AS0 schema, with explicit object pins.
-- Application workers do not receive DML credentials. All external payload
-- verification is performed by that service before registering a receipt.
CREATE SCHEMA IF NOT EXISTS qmt_storage;
CREATE TABLE IF NOT EXISTS qmt_storage.deployments (
    deployment text PRIMARY KEY, format_version integer NOT NULL CHECK(format_version=1),
    profile_sha256 bytea NOT NULL CHECK(octet_length(profile_sha256)=32),
    epoch bigint NOT NULL CHECK(epoch>0)
);
ALTER TABLE qmt_storage.deployments ADD COLUMN IF NOT EXISTS maintenance boolean NOT NULL DEFAULT false;
CREATE TABLE IF NOT EXISTS qmt_storage.restore_handoffs (
    deployment text PRIMARY KEY REFERENCES qmt_storage.deployments,
    backup_sha256 bytea NOT NULL CHECK(octet_length(backup_sha256)=32), target_identity text NOT NULL,
    status text NOT NULL CHECK(status IN ('PREPARING','ACTIVE'))
);
CREATE TABLE IF NOT EXISTS qmt_storage.receipts (
    deployment text NOT NULL REFERENCES qmt_storage.deployments,
    receipt_id text NOT NULL, stream text NOT NULL, epoch bigint NOT NULL CHECK(epoch>0),
    first_seq bigint NOT NULL CHECK(first_seq>0), last_seq bigint NOT NULL,
    payload_sha256 bytea NOT NULL CHECK(octet_length(payload_sha256)=32),
    location jsonb NOT NULL, durability text NOT NULL CHECK(durability IN ('local_durable','replicated_committed','shared_durable')),
    PRIMARY KEY(deployment,receipt_id), UNIQUE(deployment,stream,epoch,first_seq),
    CHECK(last_seq>=first_seq)
);
CREATE TABLE IF NOT EXISTS qmt_storage.operations (
    deployment text NOT NULL REFERENCES qmt_storage.deployments, op_id text NOT NULL,
    kind text NOT NULL, request_sha256 bytea NOT NULL CHECK(octet_length(request_sha256)=32),
    result jsonb NOT NULL, PRIMARY KEY(deployment,op_id)
);
CREATE TABLE IF NOT EXISTS qmt_storage.session_state (
    deployment text NOT NULL REFERENCES qmt_storage.deployments, namespace text NOT NULL,
    key text NOT NULL, revision bigint NOT NULL CHECK(revision>=0),
    payload bytea NOT NULL, payload_sha256 bytea NOT NULL CHECK(octet_length(payload_sha256)=32),
    PRIMARY KEY(deployment,namespace,key)
);
CREATE TABLE IF NOT EXISTS qmt_storage.decisions (
    deployment text NOT NULL, trading_date date NOT NULL, symbol text NOT NULL,
    period text NOT NULL CHECK(period IN ('1m','5m','15m','30m','60m')),
    label_ns bigint NOT NULL CHECK(label_ns>0), op_id text NOT NULL,
    receipt_id text NOT NULL, payload_sha256 bytea NOT NULL CHECK(octet_length(payload_sha256)=32),
    PRIMARY KEY(deployment,trading_date,symbol,period,label_ns),
    FOREIGN KEY(deployment,receipt_id) REFERENCES qmt_storage.receipts,
    FOREIGN KEY(deployment,op_id) REFERENCES qmt_storage.operations DEFERRABLE INITIALLY DEFERRED
);
CREATE TABLE IF NOT EXISTS qmt_storage.outbox (
    deployment text NOT NULL, namespace text NOT NULL, key text NOT NULL,
    revision bigint NOT NULL CHECK(revision>=0), receipt_id text NOT NULL,
    payload_sha256 bytea NOT NULL CHECK(octet_length(payload_sha256)=32),
    metadata jsonb NOT NULL, PRIMARY KEY(deployment,namespace,key),
    FOREIGN KEY(deployment,receipt_id) REFERENCES qmt_storage.receipts
);
CREATE TABLE IF NOT EXISTS qmt_storage.generations (
    deployment text NOT NULL REFERENCES qmt_storage.deployments,
    name text NOT NULL, active boolean NOT NULL,
    PRIMARY KEY(deployment,name)
);
CREATE UNIQUE INDEX IF NOT EXISTS qmt_storage_active_generation
    ON qmt_storage.generations(deployment) WHERE active;
CREATE TABLE IF NOT EXISTS qmt_storage.manifest (
    deployment text NOT NULL, batch_id text NOT NULL, receipt_id text NOT NULL,
    run text NOT NULL, shard text NOT NULL, first_seq bigint NOT NULL, last_seq bigint NOT NULL,
    row_count integer NOT NULL CHECK(row_count>0), rows_sha256 bytea NOT NULL CHECK(octet_length(rows_sha256)=32),
    object_reference jsonb, retired boolean NOT NULL DEFAULT false,
    PRIMARY KEY(deployment,batch_id), UNIQUE(deployment,run,shard,first_seq),
    FOREIGN KEY(deployment,receipt_id) REFERENCES qmt_storage.receipts,
    CHECK(first_seq>0 AND last_seq>=first_seq)
);
CREATE TABLE IF NOT EXISTS qmt_storage.publication_clock (
    deployment text PRIMARY KEY REFERENCES qmt_storage.deployments,
    value bigint NOT NULL CHECK(value>=0)
);
CREATE TABLE IF NOT EXISTS qmt_storage.imports (
    deployment text NOT NULL, generation text NOT NULL, batch_id text NOT NULL,
    status text NOT NULL CHECK(status IN ('PENDING','INGESTING','VERIFIED','QUERYABLE','QUARANTINED')),
    publication bigint, replica_proof jsonb, error text,
    PRIMARY KEY(deployment,generation,batch_id), UNIQUE(deployment,publication),
    FOREIGN KEY(deployment,generation) REFERENCES qmt_storage.generations,
    FOREIGN KEY(deployment,batch_id) REFERENCES qmt_storage.manifest
);
CREATE TABLE IF NOT EXISTS qmt_storage.snapshots (
    deployment text NOT NULL, token text NOT NULL, generation text NOT NULL,
    publication bigint NOT NULL CHECK(publication>=0), filters jsonb NOT NULL,
    coverage jsonb NOT NULL, expires_ns bigint NOT NULL,
    PRIMARY KEY(deployment,token),
    FOREIGN KEY(deployment,generation) REFERENCES qmt_storage.generations
);
CREATE TABLE IF NOT EXISTS qmt_storage.tasks (
    deployment text NOT NULL REFERENCES qmt_storage.deployments, kind text NOT NULL, key text NOT NULL,
    version bigint NOT NULL CHECK(version>=0), payload jsonb NOT NULL,
    status text NOT NULL CHECK(status IN ('PLANNED','APPLIED','CONFIRMED','FAILED')),
    payload_sha256 bytea NOT NULL CHECK(octet_length(payload_sha256)=32),
    PRIMARY KEY(deployment,kind,key)
);
CREATE TABLE IF NOT EXISTS qmt_storage.streams (
    deployment text NOT NULL REFERENCES qmt_storage.deployments,
    run text NOT NULL, shard text NOT NULL, metadata jsonb NOT NULL,
    durable bigint NOT NULL DEFAULT 0 CHECK(durable>=0), sealed boolean NOT NULL DEFAULT false,
    PRIMARY KEY(deployment,run,shard)
);
CREATE TABLE IF NOT EXISTS qmt_storage.snapshot_batches (
    deployment text NOT NULL, token text NOT NULL, batch_id text NOT NULL,
    PRIMARY KEY(deployment,token,batch_id),
    FOREIGN KEY(deployment,token) REFERENCES qmt_storage.snapshots ON DELETE CASCADE,
    FOREIGN KEY(deployment,batch_id) REFERENCES qmt_storage.manifest
);
ALTER TABLE qmt_storage.receipts ADD COLUMN IF NOT EXISTS payload_bytes bigint NOT NULL DEFAULT 0
    CHECK(payload_bytes>=0);
ALTER TABLE qmt_storage.manifest ADD COLUMN IF NOT EXISTS gaps jsonb NOT NULL DEFAULT '[]';
ALTER TABLE qmt_storage.manifest ADD COLUMN IF NOT EXISTS created_ns bigint NOT NULL DEFAULT 0;
CREATE TABLE IF NOT EXISTS qmt_storage.object_gc (
    deployment text NOT NULL, batch_id text NOT NULL, reference jsonb NOT NULL,
    status text NOT NULL CHECK(status IN ('PLANNED','CONFIRMED')),
    PRIMARY KEY(deployment,batch_id),
    FOREIGN KEY(deployment,batch_id) REFERENCES qmt_storage.manifest
);
-- Retain the high-water mark after deletion so an old enqueue/ACK cannot
-- resurrect or consume a newer logical task after reconnect.
CREATE TABLE IF NOT EXISTS qmt_storage.outbox_heads (
    deployment text NOT NULL, namespace text NOT NULL, key text NOT NULL,
    revision bigint NOT NULL CHECK(revision>=0), receipt_id text NOT NULL, metadata jsonb NOT NULL,
    PRIMARY KEY(deployment,namespace,key),
    FOREIGN KEY(deployment,receipt_id) REFERENCES qmt_storage.receipts
);
-- Immutable L1 fact/loss/control deltas. Payloads live in the native Journal.
CREATE TABLE IF NOT EXISTS qmt_storage.event_heads (
    deployment text NOT NULL REFERENCES qmt_storage.deployments, namespace text NOT NULL,
    revision bigint NOT NULL CHECK(revision>=0), checksum bytea NOT NULL CHECK(octet_length(checksum)=32),
    PRIMARY KEY(deployment,namespace)
);
CREATE TABLE IF NOT EXISTS qmt_storage.event_log (
    deployment text NOT NULL, namespace text NOT NULL, revision bigint NOT NULL CHECK(revision>0),
    receipt_id text NOT NULL, previous bytea NOT NULL CHECK(octet_length(previous)=32),
    checksum bytea NOT NULL CHECK(octet_length(checksum)=32),
    PRIMARY KEY(deployment,namespace,revision),
    FOREIGN KEY(deployment,receipt_id) REFERENCES qmt_storage.receipts
);
CREATE TABLE IF NOT EXISTS qmt_storage.journals (
    deployment text NOT NULL REFERENCES qmt_storage.deployments, journal text NOT NULL,
    generation bigint NOT NULL CHECK(generation>=0), directory text NOT NULL,
    status text NOT NULL CHECK(status IN ('ACTIVE','SEALED','PLANNED','COLLECTED')),
    PRIMARY KEY(deployment,journal,generation), UNIQUE(deployment,directory)
);
CREATE UNIQUE INDEX IF NOT EXISTS journal_one_active ON qmt_storage.journals(deployment,journal) WHERE status='ACTIVE';
ALTER TABLE qmt_storage.journals ADD COLUMN IF NOT EXISTS record_count bigint;
ALTER TABLE qmt_storage.receipts ADD COLUMN IF NOT EXISTS released boolean NOT NULL DEFAULT false;
CREATE TABLE IF NOT EXISTS qmt_storage.event_bases (
    deployment text NOT NULL, namespace text NOT NULL, revision bigint NOT NULL,
    checksum bytea NOT NULL CHECK(octet_length(checksum)=32), receipt_id text NOT NULL,
    PRIMARY KEY(deployment,namespace), FOREIGN KEY(deployment,receipt_id) REFERENCES qmt_storage.receipts
);
ALTER TABLE qmt_storage.event_bases ADD COLUMN IF NOT EXISTS payload_sha256 bytea;
CREATE TABLE IF NOT EXISTS qmt_storage.event_base_parts (
    deployment text NOT NULL, namespace text NOT NULL, ordinal integer NOT NULL CHECK(ordinal>=0),
    receipt_id text NOT NULL, PRIMARY KEY(deployment,namespace,ordinal),
    FOREIGN KEY(deployment,namespace) REFERENCES qmt_storage.event_bases ON DELETE CASCADE,
    FOREIGN KEY(deployment,receipt_id) REFERENCES qmt_storage.receipts
);
CREATE TABLE IF NOT EXISTS qmt_storage.ipc_topics (
    deployment text NOT NULL REFERENCES qmt_storage.deployments, topic text NOT NULL,
    config jsonb NOT NULL, next_sequence bigint NOT NULL DEFAULT 1,
    PRIMARY KEY(deployment,topic)
);
CREATE TABLE IF NOT EXISTS qmt_storage.ipc_topology (
    deployment text PRIMARY KEY REFERENCES qmt_storage.deployments, config jsonb NOT NULL
);
CREATE TABLE IF NOT EXISTS qmt_storage.publication_limits (
    deployment text NOT NULL REFERENCES qmt_storage.deployments, trading_date date NOT NULL,
    max_entries bigint NOT NULL CHECK(max_entries>0), used bigint NOT NULL CHECK(used>=0),
    PRIMARY KEY(deployment,trading_date)
);
CREATE TABLE IF NOT EXISTS qmt_storage.ipc_messages (
    deployment text NOT NULL, topic text NOT NULL, sequence bigint NOT NULL, key text NOT NULL,
    receipt_id text NOT NULL, checksum text NOT NULL, payload_sha256 text NOT NULL,
    PRIMARY KEY(deployment,topic,sequence), UNIQUE(deployment,topic,key),
    FOREIGN KEY(deployment,receipt_id) REFERENCES qmt_storage.receipts
);
CREATE TABLE IF NOT EXISTS qmt_storage.ipc_cursors (
    deployment text NOT NULL, topic text NOT NULL, consumer text NOT NULL, acked bigint NOT NULL DEFAULT 0,
    PRIMARY KEY(deployment,topic,consumer), FOREIGN KEY(deployment,topic) REFERENCES qmt_storage.ipc_topics
);
