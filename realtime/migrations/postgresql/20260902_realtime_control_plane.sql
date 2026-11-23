BEGIN;

CREATE SCHEMA IF NOT EXISTS realtime_control;

CREATE TABLE IF NOT EXISTS realtime_control.realtime_source_catalog (
    source_id TEXT PRIMARY KEY CHECK (source_id = lower(source_id) AND length(source_id) > 0),
    source_profile_ref TEXT NOT NULL CHECK (length(source_profile_ref) > 0),
    status TEXT NOT NULL CHECK (status IN (
        'declared', 'entitled', 'sampled', 'benchmarked', 'enabled', 'paused', 'retired'
    )),
    ws_visibility TEXT NOT NULL CHECK (ws_visibility IN ('hidden', 'internal', 'consumer')),
    config_hash CHAR(64) NOT NULL CHECK (config_hash ~ '^[0-9a-f]{64}$'),
    adapter_release TEXT NOT NULL CHECK (length(adapter_release) > 0),
    sdk_release TEXT NOT NULL CHECK (length(sdk_release) > 0),
    revision BIGINT NOT NULL CHECK (revision > 0),
    approval_ref TEXT NOT NULL CHECK (length(approval_ref) > 0),
    created_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp()
);

CREATE TABLE IF NOT EXISTS realtime_control.realtime_source_capability (
    source_id TEXT PRIMARY KEY REFERENCES realtime_control.realtime_source_catalog(source_id) ON DELETE RESTRICT,
    feed_kinds TEXT[] NOT NULL CHECK (
        cardinality(feed_kinds) > 0
        AND feed_kinds <@ ARRAY['l1_tick', 'l2_quote', 'l2_order', 'l2_transaction']::TEXT[]
    ),
    markets TEXT[] NOT NULL CHECK (cardinality(markets) > 0),
    asset_classes TEXT[] NOT NULL CHECK (cardinality(asset_classes) > 0),
    allowed_symbols TEXT[] NOT NULL CHECK (cardinality(allowed_symbols) > 0),
    max_depth INTEGER NOT NULL CHECK (max_depth > 0),
    bar_periods TEXT[] NOT NULL CHECK (
        cardinality(bar_periods) > 0
        AND bar_periods <@ ARRAY['1m', '5m', '15m', '30m', '60m']::TEXT[]
    ),
    bar_input_policy TEXT NOT NULL CHECK (bar_input_policy IN ('l1_tick_trade', 'l2_transaction')),
    field_schema_revision TEXT NOT NULL CHECK (length(field_schema_revision) > 0),
    created_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp()
);

CREATE TABLE IF NOT EXISTS realtime_control.realtime_source_profile_ref (
    source_id TEXT PRIMARY KEY REFERENCES realtime_control.realtime_source_catalog(source_id) ON DELETE RESTRICT,
    profile_ref_hash CHAR(64) NOT NULL CHECK (profile_ref_hash ~ '^[0-9a-f]{64}$'),
    secret_locator TEXT NOT NULL CHECK (length(secret_locator) > 0),
    created_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp()
);

CREATE TABLE IF NOT EXISTS realtime_control.realtime_subscription_manifest (
    manifest_hash CHAR(64) PRIMARY KEY CHECK (manifest_hash ~ '^[0-9a-f]{64}$'),
    source_id TEXT NOT NULL REFERENCES realtime_control.realtime_source_catalog(source_id) ON DELETE RESTRICT,
    catalog_revision BIGINT NOT NULL CHECK (catalog_revision > 0),
    manifest JSONB NOT NULL,
    approved_by TEXT NOT NULL CHECK (length(approved_by) > 0),
    approved_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp()
);

CREATE TABLE IF NOT EXISTS realtime_control.realtime_owner_lease (
    source_id TEXT NOT NULL REFERENCES realtime_control.realtime_source_catalog(source_id) ON DELETE RESTRICT,
    source_profile_ref TEXT NOT NULL CHECK (length(source_profile_ref) > 0),
    owner_instance_id TEXT NOT NULL CHECK (length(owner_instance_id) > 0),
    lease_id UUID NOT NULL,
    catalog_revision BIGINT NOT NULL CHECK (catalog_revision > 0),
    expires_at TIMESTAMPTZ NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY (source_id, source_profile_ref),
    UNIQUE (lease_id)
);

CREATE INDEX IF NOT EXISTS realtime_owner_lease_expiry_idx
    ON realtime_control.realtime_owner_lease (expires_at);

CREATE TABLE IF NOT EXISTS realtime_control.realtime_audit_event (
    audit_id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    event_type TEXT NOT NULL CHECK (length(event_type) > 0),
    source_id TEXT NOT NULL REFERENCES realtime_control.realtime_source_catalog(source_id) ON DELETE RESTRICT,
    source_profile_ref TEXT NOT NULL CHECK (length(source_profile_ref) > 0),
    actor TEXT NOT NULL CHECK (length(actor) > 0),
    occurred_at TIMESTAMPTZ NOT NULL,
    correlation_id TEXT NOT NULL CHECK (length(correlation_id) > 0),
    metadata JSONB NOT NULL DEFAULT '{}'::JSONB,
    created_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp()
);

CREATE INDEX IF NOT EXISTS realtime_audit_event_source_time_idx
    ON realtime_control.realtime_audit_event (source_id, occurred_at DESC);

COMMIT;
