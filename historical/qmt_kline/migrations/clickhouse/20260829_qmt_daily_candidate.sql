-- QMT DAILY CLICKHOUSE DEVELOPMENT / BENCHMARK BASELINE DDL.
-- MANUALLY_CREATED_AND_SERVER_VERIFIED / CURRENT_VIEWS_DEFERRED.
-- Verified target: ClickHouse 26.4.2.10, qmt_history_dev, eight physical tables.
-- All eight tables use disk = 'cold_hdd'; no projection, skipping index, codec,
-- or custom index_granularity is part of this baseline.

CREATE DATABASE IF NOT EXISTS qmt_history_dev;

-- Canonical Raw columns are deliberately identical in all six tables.
CREATE TABLE qmt_history_dev.qmt_kline_1m_raw
(
    `symbol` String,
    `provider_symbol` String,
    `exchange` LowCardinality(String),
    `period` LowCardinality(String),
    `adjustment` LowCardinality(String),
    `qmt_dividend_type` LowCardinality(String),
    `trade_date` Date,
    `bar_time` DateTime('Asia/Shanghai'),
    `qmt_time_ms` UInt64,
    `qmt_index` String,
    `qmt_stime` String,
    `open` Decimal(38, 16),
    `high` Decimal(38, 16),
    `low` Decimal(38, 16),
    `close` Decimal(38, 16),
    `pre_close` Decimal(38, 16),
    `volume` UInt64,
    `amount` Decimal(18, 6),
    `open_interest` UInt32,
    `settlement_price` Decimal(38, 16),
    `suspend_flag` Int16,
    `is_final` UInt8,
    `quality_status` LowCardinality(String),
    `schema_version` UInt16,
    `source_row_hash` FixedString(64),
    `run_id` String,
    `universe_snapshot_id` String,
    `manifest_sha256` FixedString(64),
    `source_file` String,
    `source_file_sha256` FixedString(64),
    `collected_at` DateTime64(3, 'UTC'),
    `ingested_at` DateTime64(3, 'UTC'),
    `revision` UInt64
)
ENGINE = MergeTree
PARTITION BY toYYYYMM(trade_date)
PRIMARY KEY (symbol, adjustment, bar_time)
ORDER BY (symbol, adjustment, bar_time, revision, run_id)
SETTINGS disk = 'cold_hdd';

CREATE TABLE qmt_history_dev.qmt_kline_5m_raw
(
    `symbol` String,
    `provider_symbol` String,
    `exchange` LowCardinality(String),
    `period` LowCardinality(String),
    `adjustment` LowCardinality(String),
    `qmt_dividend_type` LowCardinality(String),
    `trade_date` Date,
    `bar_time` DateTime('Asia/Shanghai'),
    `qmt_time_ms` UInt64,
    `qmt_index` String,
    `qmt_stime` String,
    `open` Decimal(38, 16),
    `high` Decimal(38, 16),
    `low` Decimal(38, 16),
    `close` Decimal(38, 16),
    `pre_close` Decimal(38, 16),
    `volume` UInt64,
    `amount` Decimal(18, 6),
    `open_interest` UInt32,
    `settlement_price` Decimal(38, 16),
    `suspend_flag` Int16,
    `is_final` UInt8,
    `quality_status` LowCardinality(String),
    `schema_version` UInt16,
    `source_row_hash` FixedString(64),
    `run_id` String,
    `universe_snapshot_id` String,
    `manifest_sha256` FixedString(64),
    `source_file` String,
    `source_file_sha256` FixedString(64),
    `collected_at` DateTime64(3, 'UTC'),
    `ingested_at` DateTime64(3, 'UTC'),
    `revision` UInt64
)
ENGINE = MergeTree
PARTITION BY toYYYYMM(trade_date)
PRIMARY KEY (symbol, adjustment, bar_time)
ORDER BY (symbol, adjustment, bar_time, revision, run_id)
SETTINGS disk = 'cold_hdd';

CREATE TABLE qmt_history_dev.qmt_kline_15m_raw
(
    `symbol` String,
    `provider_symbol` String,
    `exchange` LowCardinality(String),
    `period` LowCardinality(String),
    `adjustment` LowCardinality(String),
    `qmt_dividend_type` LowCardinality(String),
    `trade_date` Date,
    `bar_time` DateTime('Asia/Shanghai'),
    `qmt_time_ms` UInt64,
    `qmt_index` String,
    `qmt_stime` String,
    `open` Decimal(38, 16),
    `high` Decimal(38, 16),
    `low` Decimal(38, 16),
    `close` Decimal(38, 16),
    `pre_close` Decimal(38, 16),
    `volume` UInt64,
    `amount` Decimal(18, 6),
    `open_interest` UInt32,
    `settlement_price` Decimal(38, 16),
    `suspend_flag` Int16,
    `is_final` UInt8,
    `quality_status` LowCardinality(String),
    `schema_version` UInt16,
    `source_row_hash` FixedString(64),
    `run_id` String,
    `universe_snapshot_id` String,
    `manifest_sha256` FixedString(64),
    `source_file` String,
    `source_file_sha256` FixedString(64),
    `collected_at` DateTime64(3, 'UTC'),
    `ingested_at` DateTime64(3, 'UTC'),
    `revision` UInt64
)
ENGINE = MergeTree
PARTITION BY toYYYYMM(trade_date)
PRIMARY KEY (symbol, adjustment, bar_time)
ORDER BY (symbol, adjustment, bar_time, revision, run_id)
SETTINGS disk = 'cold_hdd';

CREATE TABLE qmt_history_dev.qmt_kline_30m_raw
(
    `symbol` String,
    `provider_symbol` String,
    `exchange` LowCardinality(String),
    `period` LowCardinality(String),
    `adjustment` LowCardinality(String),
    `qmt_dividend_type` LowCardinality(String),
    `trade_date` Date,
    `bar_time` DateTime('Asia/Shanghai'),
    `qmt_time_ms` UInt64,
    `qmt_index` String,
    `qmt_stime` String,
    `open` Decimal(38, 16),
    `high` Decimal(38, 16),
    `low` Decimal(38, 16),
    `close` Decimal(38, 16),
    `pre_close` Decimal(38, 16),
    `volume` UInt64,
    `amount` Decimal(18, 6),
    `open_interest` UInt32,
    `settlement_price` Decimal(38, 16),
    `suspend_flag` Int16,
    `is_final` UInt8,
    `quality_status` LowCardinality(String),
    `schema_version` UInt16,
    `source_row_hash` FixedString(64),
    `run_id` String,
    `universe_snapshot_id` String,
    `manifest_sha256` FixedString(64),
    `source_file` String,
    `source_file_sha256` FixedString(64),
    `collected_at` DateTime64(3, 'UTC'),
    `ingested_at` DateTime64(3, 'UTC'),
    `revision` UInt64
)
ENGINE = MergeTree
PARTITION BY toYYYYMM(trade_date)
PRIMARY KEY (symbol, adjustment, bar_time)
ORDER BY (symbol, adjustment, bar_time, revision, run_id)
SETTINGS disk = 'cold_hdd';

CREATE TABLE qmt_history_dev.qmt_kline_1h_raw
(
    `symbol` String,
    `provider_symbol` String,
    `exchange` LowCardinality(String),
    `period` LowCardinality(String),
    `adjustment` LowCardinality(String),
    `qmt_dividend_type` LowCardinality(String),
    `trade_date` Date,
    `bar_time` DateTime('Asia/Shanghai'),
    `qmt_time_ms` UInt64,
    `qmt_index` String,
    `qmt_stime` String,
    `open` Decimal(38, 16),
    `high` Decimal(38, 16),
    `low` Decimal(38, 16),
    `close` Decimal(38, 16),
    `pre_close` Decimal(38, 16),
    `volume` UInt64,
    `amount` Decimal(18, 6),
    `open_interest` UInt32,
    `settlement_price` Decimal(38, 16),
    `suspend_flag` Int16,
    `is_final` UInt8,
    `quality_status` LowCardinality(String),
    `schema_version` UInt16,
    `source_row_hash` FixedString(64),
    `run_id` String,
    `universe_snapshot_id` String,
    `manifest_sha256` FixedString(64),
    `source_file` String,
    `source_file_sha256` FixedString(64),
    `collected_at` DateTime64(3, 'UTC'),
    `ingested_at` DateTime64(3, 'UTC'),
    `revision` UInt64
)
ENGINE = MergeTree
PARTITION BY toYYYYMM(trade_date)
PRIMARY KEY (symbol, adjustment, bar_time)
ORDER BY (symbol, adjustment, bar_time, revision, run_id)
SETTINGS disk = 'cold_hdd';

CREATE TABLE qmt_history_dev.qmt_kline_1d_raw
(
    `symbol` String,
    `provider_symbol` String,
    `exchange` LowCardinality(String),
    `period` LowCardinality(String),
    `adjustment` LowCardinality(String),
    `qmt_dividend_type` LowCardinality(String),
    `trade_date` Date,
    `bar_time` DateTime('Asia/Shanghai'),
    `qmt_time_ms` UInt64,
    `qmt_index` String,
    `qmt_stime` String,
    `open` Decimal(38, 16),
    `high` Decimal(38, 16),
    `low` Decimal(38, 16),
    `close` Decimal(38, 16),
    `pre_close` Decimal(38, 16),
    `volume` UInt64,
    `amount` Decimal(18, 6),
    `open_interest` UInt32,
    `settlement_price` Decimal(38, 16),
    `suspend_flag` Int16,
    `is_final` UInt8,
    `quality_status` LowCardinality(String),
    `schema_version` UInt16,
    `source_row_hash` FixedString(64),
    `run_id` String,
    `universe_snapshot_id` String,
    `manifest_sha256` FixedString(64),
    `source_file` String,
    `source_file_sha256` FixedString(64),
    `collected_at` DateTime64(3, 'UTC'),
    `ingested_at` DateTime64(3, 'UTC'),
    `revision` UInt64
)
ENGINE = MergeTree
PARTITION BY toYear(trade_date)
PRIMARY KEY (symbol, adjustment, bar_time)
ORDER BY (symbol, adjustment, bar_time, revision, run_id)
SETTINGS disk = 'cold_hdd';

-- One append-only state ledger shared by DAILY and future WEEKLY/MONTHLY.
CREATE TABLE qmt_history_dev.qmt_ingest_runs
(
    `run_id` String,
    `state_version` UInt64,
    `state` LowCardinality(String),
    `recorded_at` DateTime64(3, 'UTC'),
    `task_kind` LowCardinality(String),
    `frequency` LowCardinality(String),
    `target_date` Date,
    `manifest_sha256` FixedString(64),
    `universe_snapshot_id` String,
    `expected_route_count` UInt16,
    `actual_route_count` UInt16,
    `expected_routes` Array(String),
    `actual_routes` Array(String),
    `file_count` UInt32,
    `row_count` UInt64,
    `byte_count` UInt64,
    `schema_version` UInt16,
    `nonempty_symbol_count` UInt32,
    `empty_symbol_count` UInt32,
    `missing_symbol_count` UInt32,
    `duplicate_key_count` UInt64,
    `route_metrics` String,
    `validation_result` LowCardinality(String),
    `validation_details` String,
    `error_message` String
)
ENGINE = MergeTree
PARTITION BY toYYYYMM(target_date)
PRIMARY KEY (run_id)
ORDER BY (run_id, state_version, recorded_at)
SETTINGS disk = 'cold_hdd';

-- One row is one symbol membership in one sealed universe snapshot.
CREATE TABLE qmt_history_dev.qmt_universe_snapshot
(
    `universe_snapshot_id` String,
    `effective_date` Date,
    `generated_at` DateTime64(3, 'UTC'),
    `source_sector` LowCardinality(String),
    `symbol` String,
    `exchange` LowCardinality(String),
    `universe_sha256` FixedString(64),
    `is_active` UInt8
)
ENGINE = MergeTree
PARTITION BY toYear(effective_date)
PRIMARY KEY (universe_snapshot_id, symbol)
ORDER BY (universe_snapshot_id, symbol, effective_date)
SETTINGS disk = 'cold_hdd';
