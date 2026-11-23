BEGIN;

CREATE TABLE IF NOT EXISTS realtime_control.realtime_source_session (
    source_session_id UUID PRIMARY KEY,
    source_generation BIGINT GENERATED ALWAYS AS IDENTITY UNIQUE,
    source_id TEXT NOT NULL REFERENCES realtime_control.realtime_source_catalog(source_id) ON DELETE RESTRICT,
    source_profile_ref TEXT NOT NULL CHECK (length(source_profile_ref) > 0),
    owner_instance_id TEXT NOT NULL CHECK (length(owner_instance_id) > 0),
    owner_lease_id UUID NOT NULL,
    catalog_revision BIGINT NOT NULL CHECK (catalog_revision > 0),
    subscription_manifest_hash CHAR(64) NOT NULL CHECK (
        subscription_manifest_hash ~ '^[0-9a-f]{64}$'
    ),
    source_sdk_release TEXT NOT NULL CHECK (length(source_sdk_release) > 0),
    source_field_schema_revision TEXT NOT NULL CHECK (length(source_field_schema_revision) > 0),
    activation_reason TEXT NOT NULL CHECK (activation_reason IN (
        'sdk_connect', 'sdk_reconnect', 'subscription_change',
        'field_schema_change', 'controlled_switch'
    )),
    started_at TIMESTAMPTZ NOT NULL,
    ended_at TIMESTAMPTZ,
    end_reason TEXT,
    CHECK (
        (ended_at IS NULL AND end_reason IS NULL)
        OR (ended_at IS NOT NULL AND length(end_reason) > 0 AND ended_at >= started_at)
    ),
    UNIQUE (source_id, source_profile_ref, source_generation)
);

CREATE UNIQUE INDEX IF NOT EXISTS realtime_source_session_active_idx
    ON realtime_control.realtime_source_session (source_id, source_profile_ref)
    WHERE ended_at IS NULL;

CREATE INDEX IF NOT EXISTS realtime_source_session_source_generation_idx
    ON realtime_control.realtime_source_session (source_id, source_generation DESC);

COMMIT;
