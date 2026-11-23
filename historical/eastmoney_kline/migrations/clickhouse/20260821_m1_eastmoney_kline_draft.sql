-- DRAFT: based on the 24/24 capability matrix; validate server version and storage policy before execution.

CREATE DATABASE IF NOT EXISTS m1_eastmoney;

CREATE TABLE IF NOT EXISTS m1_eastmoney.stock_kline_1m_none
(
    `source` LowCardinality(String),
    `source_dataset_id` LowCardinality(String),
    `asset_class` LowCardinality(String),
    `exchange` LowCardinality(String),
    `symbol` String,
    `provider_security_id` String,
    `bar_period` LowCardinality(String),
    `interval_minutes` Nullable(UInt16),
    `adjustment` LowCardinality(String),
    `trade_date` Date,
    `bar_start` DateTime64(3, 'Asia/Shanghai'),
    `provider_bar_time` String,
    `open` Decimal(24, 8),
    `high` Decimal(24, 8),
    `low` Decimal(24, 8),
    `close` Decimal(24, 8),
    `volume` Decimal(38, 6),
    `amount` Decimal(38, 6),
    `amplitude_pct` Nullable(Decimal(20, 8)),
    `change_pct` Nullable(Decimal(20, 8)),
    `change_amount` Nullable(Decimal(24, 8)),
    `turnover_pct` Nullable(Decimal(20, 8)),
    `pre_close` Nullable(Decimal(24, 8)),
    `volume_unit` LowCardinality(String),
    `amount_unit` LowCardinality(String),
    `is_final` UInt8,
    `quality_status` LowCardinality(String),
    `source_endpoint` String,
    `source_fields_version` LowCardinality(String),
    `source_row_hash` FixedString(64),
    `manifest_id` String,
    `source_fetched_at` DateTime64(3, 'UTC'),
    `ingested_at` DateTime64(3, 'UTC'),
    `revision` UInt64
)
ENGINE = ReplacingMergeTree(revision)
PARTITION BY toYYYYMM(trade_date)
ORDER BY (exchange, symbol, bar_start)
SETTINGS storage_policy = 'history_cold';

CREATE VIEW IF NOT EXISTS m1_eastmoney.stock_kline_1m_none_current AS
SELECT * FROM m1_eastmoney.stock_kline_1m_none FINAL;

CREATE TABLE IF NOT EXISTS m1_eastmoney.stock_kline_1m_qfq
(
    `source` LowCardinality(String),
    `source_dataset_id` LowCardinality(String),
    `asset_class` LowCardinality(String),
    `exchange` LowCardinality(String),
    `symbol` String,
    `provider_security_id` String,
    `bar_period` LowCardinality(String),
    `interval_minutes` Nullable(UInt16),
    `adjustment` LowCardinality(String),
    `trade_date` Date,
    `bar_start` DateTime64(3, 'Asia/Shanghai'),
    `provider_bar_time` String,
    `open` Decimal(24, 8),
    `high` Decimal(24, 8),
    `low` Decimal(24, 8),
    `close` Decimal(24, 8),
    `volume` Decimal(38, 6),
    `amount` Decimal(38, 6),
    `amplitude_pct` Nullable(Decimal(20, 8)),
    `change_pct` Nullable(Decimal(20, 8)),
    `change_amount` Nullable(Decimal(24, 8)),
    `turnover_pct` Nullable(Decimal(20, 8)),
    `pre_close` Nullable(Decimal(24, 8)),
    `volume_unit` LowCardinality(String),
    `amount_unit` LowCardinality(String),
    `is_final` UInt8,
    `quality_status` LowCardinality(String),
    `source_endpoint` String,
    `source_fields_version` LowCardinality(String),
    `source_row_hash` FixedString(64),
    `manifest_id` String,
    `source_fetched_at` DateTime64(3, 'UTC'),
    `ingested_at` DateTime64(3, 'UTC'),
    `revision` UInt64
)
ENGINE = ReplacingMergeTree(revision)
PARTITION BY toYYYYMM(trade_date)
ORDER BY (exchange, symbol, bar_start)
SETTINGS storage_policy = 'history_cold';

CREATE VIEW IF NOT EXISTS m1_eastmoney.stock_kline_1m_qfq_current AS
SELECT * FROM m1_eastmoney.stock_kline_1m_qfq FINAL;

CREATE TABLE IF NOT EXISTS m1_eastmoney.stock_kline_1m_hfq
(
    `source` LowCardinality(String),
    `source_dataset_id` LowCardinality(String),
    `asset_class` LowCardinality(String),
    `exchange` LowCardinality(String),
    `symbol` String,
    `provider_security_id` String,
    `bar_period` LowCardinality(String),
    `interval_minutes` Nullable(UInt16),
    `adjustment` LowCardinality(String),
    `trade_date` Date,
    `bar_start` DateTime64(3, 'Asia/Shanghai'),
    `provider_bar_time` String,
    `open` Decimal(24, 8),
    `high` Decimal(24, 8),
    `low` Decimal(24, 8),
    `close` Decimal(24, 8),
    `volume` Decimal(38, 6),
    `amount` Decimal(38, 6),
    `amplitude_pct` Nullable(Decimal(20, 8)),
    `change_pct` Nullable(Decimal(20, 8)),
    `change_amount` Nullable(Decimal(24, 8)),
    `turnover_pct` Nullable(Decimal(20, 8)),
    `pre_close` Nullable(Decimal(24, 8)),
    `volume_unit` LowCardinality(String),
    `amount_unit` LowCardinality(String),
    `is_final` UInt8,
    `quality_status` LowCardinality(String),
    `source_endpoint` String,
    `source_fields_version` LowCardinality(String),
    `source_row_hash` FixedString(64),
    `manifest_id` String,
    `source_fetched_at` DateTime64(3, 'UTC'),
    `ingested_at` DateTime64(3, 'UTC'),
    `revision` UInt64
)
ENGINE = ReplacingMergeTree(revision)
PARTITION BY toYYYYMM(trade_date)
ORDER BY (exchange, symbol, bar_start)
SETTINGS storage_policy = 'history_cold';

CREATE VIEW IF NOT EXISTS m1_eastmoney.stock_kline_1m_hfq_current AS
SELECT * FROM m1_eastmoney.stock_kline_1m_hfq FINAL;

CREATE TABLE IF NOT EXISTS m1_eastmoney.stock_kline_5m_none
(
    `source` LowCardinality(String),
    `source_dataset_id` LowCardinality(String),
    `asset_class` LowCardinality(String),
    `exchange` LowCardinality(String),
    `symbol` String,
    `provider_security_id` String,
    `bar_period` LowCardinality(String),
    `interval_minutes` Nullable(UInt16),
    `adjustment` LowCardinality(String),
    `trade_date` Date,
    `bar_start` DateTime64(3, 'Asia/Shanghai'),
    `provider_bar_time` String,
    `open` Decimal(24, 8),
    `high` Decimal(24, 8),
    `low` Decimal(24, 8),
    `close` Decimal(24, 8),
    `volume` Decimal(38, 6),
    `amount` Decimal(38, 6),
    `amplitude_pct` Nullable(Decimal(20, 8)),
    `change_pct` Nullable(Decimal(20, 8)),
    `change_amount` Nullable(Decimal(24, 8)),
    `turnover_pct` Nullable(Decimal(20, 8)),
    `pre_close` Nullable(Decimal(24, 8)),
    `volume_unit` LowCardinality(String),
    `amount_unit` LowCardinality(String),
    `is_final` UInt8,
    `quality_status` LowCardinality(String),
    `source_endpoint` String,
    `source_fields_version` LowCardinality(String),
    `source_row_hash` FixedString(64),
    `manifest_id` String,
    `source_fetched_at` DateTime64(3, 'UTC'),
    `ingested_at` DateTime64(3, 'UTC'),
    `revision` UInt64
)
ENGINE = ReplacingMergeTree(revision)
PARTITION BY toYYYYMM(trade_date)
ORDER BY (exchange, symbol, bar_start)
SETTINGS storage_policy = 'history_cold';

CREATE VIEW IF NOT EXISTS m1_eastmoney.stock_kline_5m_none_current AS
SELECT * FROM m1_eastmoney.stock_kline_5m_none FINAL;

CREATE TABLE IF NOT EXISTS m1_eastmoney.stock_kline_5m_qfq
(
    `source` LowCardinality(String),
    `source_dataset_id` LowCardinality(String),
    `asset_class` LowCardinality(String),
    `exchange` LowCardinality(String),
    `symbol` String,
    `provider_security_id` String,
    `bar_period` LowCardinality(String),
    `interval_minutes` Nullable(UInt16),
    `adjustment` LowCardinality(String),
    `trade_date` Date,
    `bar_start` DateTime64(3, 'Asia/Shanghai'),
    `provider_bar_time` String,
    `open` Decimal(24, 8),
    `high` Decimal(24, 8),
    `low` Decimal(24, 8),
    `close` Decimal(24, 8),
    `volume` Decimal(38, 6),
    `amount` Decimal(38, 6),
    `amplitude_pct` Nullable(Decimal(20, 8)),
    `change_pct` Nullable(Decimal(20, 8)),
    `change_amount` Nullable(Decimal(24, 8)),
    `turnover_pct` Nullable(Decimal(20, 8)),
    `pre_close` Nullable(Decimal(24, 8)),
    `volume_unit` LowCardinality(String),
    `amount_unit` LowCardinality(String),
    `is_final` UInt8,
    `quality_status` LowCardinality(String),
    `source_endpoint` String,
    `source_fields_version` LowCardinality(String),
    `source_row_hash` FixedString(64),
    `manifest_id` String,
    `source_fetched_at` DateTime64(3, 'UTC'),
    `ingested_at` DateTime64(3, 'UTC'),
    `revision` UInt64
)
ENGINE = ReplacingMergeTree(revision)
PARTITION BY toYYYYMM(trade_date)
ORDER BY (exchange, symbol, bar_start)
SETTINGS storage_policy = 'history_cold';

CREATE VIEW IF NOT EXISTS m1_eastmoney.stock_kline_5m_qfq_current AS
SELECT * FROM m1_eastmoney.stock_kline_5m_qfq FINAL;

CREATE TABLE IF NOT EXISTS m1_eastmoney.stock_kline_5m_hfq
(
    `source` LowCardinality(String),
    `source_dataset_id` LowCardinality(String),
    `asset_class` LowCardinality(String),
    `exchange` LowCardinality(String),
    `symbol` String,
    `provider_security_id` String,
    `bar_period` LowCardinality(String),
    `interval_minutes` Nullable(UInt16),
    `adjustment` LowCardinality(String),
    `trade_date` Date,
    `bar_start` DateTime64(3, 'Asia/Shanghai'),
    `provider_bar_time` String,
    `open` Decimal(24, 8),
    `high` Decimal(24, 8),
    `low` Decimal(24, 8),
    `close` Decimal(24, 8),
    `volume` Decimal(38, 6),
    `amount` Decimal(38, 6),
    `amplitude_pct` Nullable(Decimal(20, 8)),
    `change_pct` Nullable(Decimal(20, 8)),
    `change_amount` Nullable(Decimal(24, 8)),
    `turnover_pct` Nullable(Decimal(20, 8)),
    `pre_close` Nullable(Decimal(24, 8)),
    `volume_unit` LowCardinality(String),
    `amount_unit` LowCardinality(String),
    `is_final` UInt8,
    `quality_status` LowCardinality(String),
    `source_endpoint` String,
    `source_fields_version` LowCardinality(String),
    `source_row_hash` FixedString(64),
    `manifest_id` String,
    `source_fetched_at` DateTime64(3, 'UTC'),
    `ingested_at` DateTime64(3, 'UTC'),
    `revision` UInt64
)
ENGINE = ReplacingMergeTree(revision)
PARTITION BY toYYYYMM(trade_date)
ORDER BY (exchange, symbol, bar_start)
SETTINGS storage_policy = 'history_cold';

CREATE VIEW IF NOT EXISTS m1_eastmoney.stock_kline_5m_hfq_current AS
SELECT * FROM m1_eastmoney.stock_kline_5m_hfq FINAL;

CREATE TABLE IF NOT EXISTS m1_eastmoney.stock_kline_15m_none
(
    `source` LowCardinality(String),
    `source_dataset_id` LowCardinality(String),
    `asset_class` LowCardinality(String),
    `exchange` LowCardinality(String),
    `symbol` String,
    `provider_security_id` String,
    `bar_period` LowCardinality(String),
    `interval_minutes` Nullable(UInt16),
    `adjustment` LowCardinality(String),
    `trade_date` Date,
    `bar_start` DateTime64(3, 'Asia/Shanghai'),
    `provider_bar_time` String,
    `open` Decimal(24, 8),
    `high` Decimal(24, 8),
    `low` Decimal(24, 8),
    `close` Decimal(24, 8),
    `volume` Decimal(38, 6),
    `amount` Decimal(38, 6),
    `amplitude_pct` Nullable(Decimal(20, 8)),
    `change_pct` Nullable(Decimal(20, 8)),
    `change_amount` Nullable(Decimal(24, 8)),
    `turnover_pct` Nullable(Decimal(20, 8)),
    `pre_close` Nullable(Decimal(24, 8)),
    `volume_unit` LowCardinality(String),
    `amount_unit` LowCardinality(String),
    `is_final` UInt8,
    `quality_status` LowCardinality(String),
    `source_endpoint` String,
    `source_fields_version` LowCardinality(String),
    `source_row_hash` FixedString(64),
    `manifest_id` String,
    `source_fetched_at` DateTime64(3, 'UTC'),
    `ingested_at` DateTime64(3, 'UTC'),
    `revision` UInt64
)
ENGINE = ReplacingMergeTree(revision)
PARTITION BY toYYYYMM(trade_date)
ORDER BY (exchange, symbol, bar_start)
SETTINGS storage_policy = 'history_cold';

CREATE VIEW IF NOT EXISTS m1_eastmoney.stock_kline_15m_none_current AS
SELECT * FROM m1_eastmoney.stock_kline_15m_none FINAL;

CREATE TABLE IF NOT EXISTS m1_eastmoney.stock_kline_15m_qfq
(
    `source` LowCardinality(String),
    `source_dataset_id` LowCardinality(String),
    `asset_class` LowCardinality(String),
    `exchange` LowCardinality(String),
    `symbol` String,
    `provider_security_id` String,
    `bar_period` LowCardinality(String),
    `interval_minutes` Nullable(UInt16),
    `adjustment` LowCardinality(String),
    `trade_date` Date,
    `bar_start` DateTime64(3, 'Asia/Shanghai'),
    `provider_bar_time` String,
    `open` Decimal(24, 8),
    `high` Decimal(24, 8),
    `low` Decimal(24, 8),
    `close` Decimal(24, 8),
    `volume` Decimal(38, 6),
    `amount` Decimal(38, 6),
    `amplitude_pct` Nullable(Decimal(20, 8)),
    `change_pct` Nullable(Decimal(20, 8)),
    `change_amount` Nullable(Decimal(24, 8)),
    `turnover_pct` Nullable(Decimal(20, 8)),
    `pre_close` Nullable(Decimal(24, 8)),
    `volume_unit` LowCardinality(String),
    `amount_unit` LowCardinality(String),
    `is_final` UInt8,
    `quality_status` LowCardinality(String),
    `source_endpoint` String,
    `source_fields_version` LowCardinality(String),
    `source_row_hash` FixedString(64),
    `manifest_id` String,
    `source_fetched_at` DateTime64(3, 'UTC'),
    `ingested_at` DateTime64(3, 'UTC'),
    `revision` UInt64
)
ENGINE = ReplacingMergeTree(revision)
PARTITION BY toYYYYMM(trade_date)
ORDER BY (exchange, symbol, bar_start)
SETTINGS storage_policy = 'history_cold';

CREATE VIEW IF NOT EXISTS m1_eastmoney.stock_kline_15m_qfq_current AS
SELECT * FROM m1_eastmoney.stock_kline_15m_qfq FINAL;

CREATE TABLE IF NOT EXISTS m1_eastmoney.stock_kline_15m_hfq
(
    `source` LowCardinality(String),
    `source_dataset_id` LowCardinality(String),
    `asset_class` LowCardinality(String),
    `exchange` LowCardinality(String),
    `symbol` String,
    `provider_security_id` String,
    `bar_period` LowCardinality(String),
    `interval_minutes` Nullable(UInt16),
    `adjustment` LowCardinality(String),
    `trade_date` Date,
    `bar_start` DateTime64(3, 'Asia/Shanghai'),
    `provider_bar_time` String,
    `open` Decimal(24, 8),
    `high` Decimal(24, 8),
    `low` Decimal(24, 8),
    `close` Decimal(24, 8),
    `volume` Decimal(38, 6),
    `amount` Decimal(38, 6),
    `amplitude_pct` Nullable(Decimal(20, 8)),
    `change_pct` Nullable(Decimal(20, 8)),
    `change_amount` Nullable(Decimal(24, 8)),
    `turnover_pct` Nullable(Decimal(20, 8)),
    `pre_close` Nullable(Decimal(24, 8)),
    `volume_unit` LowCardinality(String),
    `amount_unit` LowCardinality(String),
    `is_final` UInt8,
    `quality_status` LowCardinality(String),
    `source_endpoint` String,
    `source_fields_version` LowCardinality(String),
    `source_row_hash` FixedString(64),
    `manifest_id` String,
    `source_fetched_at` DateTime64(3, 'UTC'),
    `ingested_at` DateTime64(3, 'UTC'),
    `revision` UInt64
)
ENGINE = ReplacingMergeTree(revision)
PARTITION BY toYYYYMM(trade_date)
ORDER BY (exchange, symbol, bar_start)
SETTINGS storage_policy = 'history_cold';

CREATE VIEW IF NOT EXISTS m1_eastmoney.stock_kline_15m_hfq_current AS
SELECT * FROM m1_eastmoney.stock_kline_15m_hfq FINAL;

CREATE TABLE IF NOT EXISTS m1_eastmoney.stock_kline_30m_none
(
    `source` LowCardinality(String),
    `source_dataset_id` LowCardinality(String),
    `asset_class` LowCardinality(String),
    `exchange` LowCardinality(String),
    `symbol` String,
    `provider_security_id` String,
    `bar_period` LowCardinality(String),
    `interval_minutes` Nullable(UInt16),
    `adjustment` LowCardinality(String),
    `trade_date` Date,
    `bar_start` DateTime64(3, 'Asia/Shanghai'),
    `provider_bar_time` String,
    `open` Decimal(24, 8),
    `high` Decimal(24, 8),
    `low` Decimal(24, 8),
    `close` Decimal(24, 8),
    `volume` Decimal(38, 6),
    `amount` Decimal(38, 6),
    `amplitude_pct` Nullable(Decimal(20, 8)),
    `change_pct` Nullable(Decimal(20, 8)),
    `change_amount` Nullable(Decimal(24, 8)),
    `turnover_pct` Nullable(Decimal(20, 8)),
    `pre_close` Nullable(Decimal(24, 8)),
    `volume_unit` LowCardinality(String),
    `amount_unit` LowCardinality(String),
    `is_final` UInt8,
    `quality_status` LowCardinality(String),
    `source_endpoint` String,
    `source_fields_version` LowCardinality(String),
    `source_row_hash` FixedString(64),
    `manifest_id` String,
    `source_fetched_at` DateTime64(3, 'UTC'),
    `ingested_at` DateTime64(3, 'UTC'),
    `revision` UInt64
)
ENGINE = ReplacingMergeTree(revision)
PARTITION BY toYYYYMM(trade_date)
ORDER BY (exchange, symbol, bar_start)
SETTINGS storage_policy = 'history_cold';

CREATE VIEW IF NOT EXISTS m1_eastmoney.stock_kline_30m_none_current AS
SELECT * FROM m1_eastmoney.stock_kline_30m_none FINAL;

CREATE TABLE IF NOT EXISTS m1_eastmoney.stock_kline_30m_qfq
(
    `source` LowCardinality(String),
    `source_dataset_id` LowCardinality(String),
    `asset_class` LowCardinality(String),
    `exchange` LowCardinality(String),
    `symbol` String,
    `provider_security_id` String,
    `bar_period` LowCardinality(String),
    `interval_minutes` Nullable(UInt16),
    `adjustment` LowCardinality(String),
    `trade_date` Date,
    `bar_start` DateTime64(3, 'Asia/Shanghai'),
    `provider_bar_time` String,
    `open` Decimal(24, 8),
    `high` Decimal(24, 8),
    `low` Decimal(24, 8),
    `close` Decimal(24, 8),
    `volume` Decimal(38, 6),
    `amount` Decimal(38, 6),
    `amplitude_pct` Nullable(Decimal(20, 8)),
    `change_pct` Nullable(Decimal(20, 8)),
    `change_amount` Nullable(Decimal(24, 8)),
    `turnover_pct` Nullable(Decimal(20, 8)),
    `pre_close` Nullable(Decimal(24, 8)),
    `volume_unit` LowCardinality(String),
    `amount_unit` LowCardinality(String),
    `is_final` UInt8,
    `quality_status` LowCardinality(String),
    `source_endpoint` String,
    `source_fields_version` LowCardinality(String),
    `source_row_hash` FixedString(64),
    `manifest_id` String,
    `source_fetched_at` DateTime64(3, 'UTC'),
    `ingested_at` DateTime64(3, 'UTC'),
    `revision` UInt64
)
ENGINE = ReplacingMergeTree(revision)
PARTITION BY toYYYYMM(trade_date)
ORDER BY (exchange, symbol, bar_start)
SETTINGS storage_policy = 'history_cold';

CREATE VIEW IF NOT EXISTS m1_eastmoney.stock_kline_30m_qfq_current AS
SELECT * FROM m1_eastmoney.stock_kline_30m_qfq FINAL;

CREATE TABLE IF NOT EXISTS m1_eastmoney.stock_kline_30m_hfq
(
    `source` LowCardinality(String),
    `source_dataset_id` LowCardinality(String),
    `asset_class` LowCardinality(String),
    `exchange` LowCardinality(String),
    `symbol` String,
    `provider_security_id` String,
    `bar_period` LowCardinality(String),
    `interval_minutes` Nullable(UInt16),
    `adjustment` LowCardinality(String),
    `trade_date` Date,
    `bar_start` DateTime64(3, 'Asia/Shanghai'),
    `provider_bar_time` String,
    `open` Decimal(24, 8),
    `high` Decimal(24, 8),
    `low` Decimal(24, 8),
    `close` Decimal(24, 8),
    `volume` Decimal(38, 6),
    `amount` Decimal(38, 6),
    `amplitude_pct` Nullable(Decimal(20, 8)),
    `change_pct` Nullable(Decimal(20, 8)),
    `change_amount` Nullable(Decimal(24, 8)),
    `turnover_pct` Nullable(Decimal(20, 8)),
    `pre_close` Nullable(Decimal(24, 8)),
    `volume_unit` LowCardinality(String),
    `amount_unit` LowCardinality(String),
    `is_final` UInt8,
    `quality_status` LowCardinality(String),
    `source_endpoint` String,
    `source_fields_version` LowCardinality(String),
    `source_row_hash` FixedString(64),
    `manifest_id` String,
    `source_fetched_at` DateTime64(3, 'UTC'),
    `ingested_at` DateTime64(3, 'UTC'),
    `revision` UInt64
)
ENGINE = ReplacingMergeTree(revision)
PARTITION BY toYYYYMM(trade_date)
ORDER BY (exchange, symbol, bar_start)
SETTINGS storage_policy = 'history_cold';

CREATE VIEW IF NOT EXISTS m1_eastmoney.stock_kline_30m_hfq_current AS
SELECT * FROM m1_eastmoney.stock_kline_30m_hfq FINAL;

CREATE TABLE IF NOT EXISTS m1_eastmoney.stock_kline_60m_none
(
    `source` LowCardinality(String),
    `source_dataset_id` LowCardinality(String),
    `asset_class` LowCardinality(String),
    `exchange` LowCardinality(String),
    `symbol` String,
    `provider_security_id` String,
    `bar_period` LowCardinality(String),
    `interval_minutes` Nullable(UInt16),
    `adjustment` LowCardinality(String),
    `trade_date` Date,
    `bar_start` DateTime64(3, 'Asia/Shanghai'),
    `provider_bar_time` String,
    `open` Decimal(24, 8),
    `high` Decimal(24, 8),
    `low` Decimal(24, 8),
    `close` Decimal(24, 8),
    `volume` Decimal(38, 6),
    `amount` Decimal(38, 6),
    `amplitude_pct` Nullable(Decimal(20, 8)),
    `change_pct` Nullable(Decimal(20, 8)),
    `change_amount` Nullable(Decimal(24, 8)),
    `turnover_pct` Nullable(Decimal(20, 8)),
    `pre_close` Nullable(Decimal(24, 8)),
    `volume_unit` LowCardinality(String),
    `amount_unit` LowCardinality(String),
    `is_final` UInt8,
    `quality_status` LowCardinality(String),
    `source_endpoint` String,
    `source_fields_version` LowCardinality(String),
    `source_row_hash` FixedString(64),
    `manifest_id` String,
    `source_fetched_at` DateTime64(3, 'UTC'),
    `ingested_at` DateTime64(3, 'UTC'),
    `revision` UInt64
)
ENGINE = ReplacingMergeTree(revision)
PARTITION BY toYYYYMM(trade_date)
ORDER BY (exchange, symbol, bar_start)
SETTINGS storage_policy = 'history_cold';

CREATE VIEW IF NOT EXISTS m1_eastmoney.stock_kline_60m_none_current AS
SELECT * FROM m1_eastmoney.stock_kline_60m_none FINAL;

CREATE TABLE IF NOT EXISTS m1_eastmoney.stock_kline_60m_qfq
(
    `source` LowCardinality(String),
    `source_dataset_id` LowCardinality(String),
    `asset_class` LowCardinality(String),
    `exchange` LowCardinality(String),
    `symbol` String,
    `provider_security_id` String,
    `bar_period` LowCardinality(String),
    `interval_minutes` Nullable(UInt16),
    `adjustment` LowCardinality(String),
    `trade_date` Date,
    `bar_start` DateTime64(3, 'Asia/Shanghai'),
    `provider_bar_time` String,
    `open` Decimal(24, 8),
    `high` Decimal(24, 8),
    `low` Decimal(24, 8),
    `close` Decimal(24, 8),
    `volume` Decimal(38, 6),
    `amount` Decimal(38, 6),
    `amplitude_pct` Nullable(Decimal(20, 8)),
    `change_pct` Nullable(Decimal(20, 8)),
    `change_amount` Nullable(Decimal(24, 8)),
    `turnover_pct` Nullable(Decimal(20, 8)),
    `pre_close` Nullable(Decimal(24, 8)),
    `volume_unit` LowCardinality(String),
    `amount_unit` LowCardinality(String),
    `is_final` UInt8,
    `quality_status` LowCardinality(String),
    `source_endpoint` String,
    `source_fields_version` LowCardinality(String),
    `source_row_hash` FixedString(64),
    `manifest_id` String,
    `source_fetched_at` DateTime64(3, 'UTC'),
    `ingested_at` DateTime64(3, 'UTC'),
    `revision` UInt64
)
ENGINE = ReplacingMergeTree(revision)
PARTITION BY toYYYYMM(trade_date)
ORDER BY (exchange, symbol, bar_start)
SETTINGS storage_policy = 'history_cold';

CREATE VIEW IF NOT EXISTS m1_eastmoney.stock_kline_60m_qfq_current AS
SELECT * FROM m1_eastmoney.stock_kline_60m_qfq FINAL;

CREATE TABLE IF NOT EXISTS m1_eastmoney.stock_kline_60m_hfq
(
    `source` LowCardinality(String),
    `source_dataset_id` LowCardinality(String),
    `asset_class` LowCardinality(String),
    `exchange` LowCardinality(String),
    `symbol` String,
    `provider_security_id` String,
    `bar_period` LowCardinality(String),
    `interval_minutes` Nullable(UInt16),
    `adjustment` LowCardinality(String),
    `trade_date` Date,
    `bar_start` DateTime64(3, 'Asia/Shanghai'),
    `provider_bar_time` String,
    `open` Decimal(24, 8),
    `high` Decimal(24, 8),
    `low` Decimal(24, 8),
    `close` Decimal(24, 8),
    `volume` Decimal(38, 6),
    `amount` Decimal(38, 6),
    `amplitude_pct` Nullable(Decimal(20, 8)),
    `change_pct` Nullable(Decimal(20, 8)),
    `change_amount` Nullable(Decimal(24, 8)),
    `turnover_pct` Nullable(Decimal(20, 8)),
    `pre_close` Nullable(Decimal(24, 8)),
    `volume_unit` LowCardinality(String),
    `amount_unit` LowCardinality(String),
    `is_final` UInt8,
    `quality_status` LowCardinality(String),
    `source_endpoint` String,
    `source_fields_version` LowCardinality(String),
    `source_row_hash` FixedString(64),
    `manifest_id` String,
    `source_fetched_at` DateTime64(3, 'UTC'),
    `ingested_at` DateTime64(3, 'UTC'),
    `revision` UInt64
)
ENGINE = ReplacingMergeTree(revision)
PARTITION BY toYYYYMM(trade_date)
ORDER BY (exchange, symbol, bar_start)
SETTINGS storage_policy = 'history_cold';

CREATE VIEW IF NOT EXISTS m1_eastmoney.stock_kline_60m_hfq_current AS
SELECT * FROM m1_eastmoney.stock_kline_60m_hfq FINAL;

CREATE TABLE IF NOT EXISTS m1_eastmoney.stock_kline_1d_none
(
    `source` LowCardinality(String),
    `source_dataset_id` LowCardinality(String),
    `asset_class` LowCardinality(String),
    `exchange` LowCardinality(String),
    `symbol` String,
    `provider_security_id` String,
    `bar_period` LowCardinality(String),
    `interval_minutes` Nullable(UInt16),
    `adjustment` LowCardinality(String),
    `trade_date` Date,
    `bar_start` DateTime64(3, 'Asia/Shanghai'),
    `provider_bar_time` String,
    `open` Decimal(24, 8),
    `high` Decimal(24, 8),
    `low` Decimal(24, 8),
    `close` Decimal(24, 8),
    `volume` Decimal(38, 6),
    `amount` Decimal(38, 6),
    `amplitude_pct` Nullable(Decimal(20, 8)),
    `change_pct` Nullable(Decimal(20, 8)),
    `change_amount` Nullable(Decimal(24, 8)),
    `turnover_pct` Nullable(Decimal(20, 8)),
    `pre_close` Nullable(Decimal(24, 8)),
    `volume_unit` LowCardinality(String),
    `amount_unit` LowCardinality(String),
    `is_final` UInt8,
    `quality_status` LowCardinality(String),
    `source_endpoint` String,
    `source_fields_version` LowCardinality(String),
    `source_row_hash` FixedString(64),
    `manifest_id` String,
    `source_fetched_at` DateTime64(3, 'UTC'),
    `ingested_at` DateTime64(3, 'UTC'),
    `revision` UInt64
)
ENGINE = ReplacingMergeTree(revision)
PARTITION BY toYYYYMM(trade_date)
ORDER BY (exchange, symbol, bar_start)
SETTINGS storage_policy = 'history_cold';

CREATE VIEW IF NOT EXISTS m1_eastmoney.stock_kline_1d_none_current AS
SELECT * FROM m1_eastmoney.stock_kline_1d_none FINAL;

CREATE TABLE IF NOT EXISTS m1_eastmoney.stock_kline_1d_qfq
(
    `source` LowCardinality(String),
    `source_dataset_id` LowCardinality(String),
    `asset_class` LowCardinality(String),
    `exchange` LowCardinality(String),
    `symbol` String,
    `provider_security_id` String,
    `bar_period` LowCardinality(String),
    `interval_minutes` Nullable(UInt16),
    `adjustment` LowCardinality(String),
    `trade_date` Date,
    `bar_start` DateTime64(3, 'Asia/Shanghai'),
    `provider_bar_time` String,
    `open` Decimal(24, 8),
    `high` Decimal(24, 8),
    `low` Decimal(24, 8),
    `close` Decimal(24, 8),
    `volume` Decimal(38, 6),
    `amount` Decimal(38, 6),
    `amplitude_pct` Nullable(Decimal(20, 8)),
    `change_pct` Nullable(Decimal(20, 8)),
    `change_amount` Nullable(Decimal(24, 8)),
    `turnover_pct` Nullable(Decimal(20, 8)),
    `pre_close` Nullable(Decimal(24, 8)),
    `volume_unit` LowCardinality(String),
    `amount_unit` LowCardinality(String),
    `is_final` UInt8,
    `quality_status` LowCardinality(String),
    `source_endpoint` String,
    `source_fields_version` LowCardinality(String),
    `source_row_hash` FixedString(64),
    `manifest_id` String,
    `source_fetched_at` DateTime64(3, 'UTC'),
    `ingested_at` DateTime64(3, 'UTC'),
    `revision` UInt64
)
ENGINE = ReplacingMergeTree(revision)
PARTITION BY toYYYYMM(trade_date)
ORDER BY (exchange, symbol, bar_start)
SETTINGS storage_policy = 'history_cold';

CREATE VIEW IF NOT EXISTS m1_eastmoney.stock_kline_1d_qfq_current AS
SELECT * FROM m1_eastmoney.stock_kline_1d_qfq FINAL;

CREATE TABLE IF NOT EXISTS m1_eastmoney.stock_kline_1d_hfq
(
    `source` LowCardinality(String),
    `source_dataset_id` LowCardinality(String),
    `asset_class` LowCardinality(String),
    `exchange` LowCardinality(String),
    `symbol` String,
    `provider_security_id` String,
    `bar_period` LowCardinality(String),
    `interval_minutes` Nullable(UInt16),
    `adjustment` LowCardinality(String),
    `trade_date` Date,
    `bar_start` DateTime64(3, 'Asia/Shanghai'),
    `provider_bar_time` String,
    `open` Decimal(24, 8),
    `high` Decimal(24, 8),
    `low` Decimal(24, 8),
    `close` Decimal(24, 8),
    `volume` Decimal(38, 6),
    `amount` Decimal(38, 6),
    `amplitude_pct` Nullable(Decimal(20, 8)),
    `change_pct` Nullable(Decimal(20, 8)),
    `change_amount` Nullable(Decimal(24, 8)),
    `turnover_pct` Nullable(Decimal(20, 8)),
    `pre_close` Nullable(Decimal(24, 8)),
    `volume_unit` LowCardinality(String),
    `amount_unit` LowCardinality(String),
    `is_final` UInt8,
    `quality_status` LowCardinality(String),
    `source_endpoint` String,
    `source_fields_version` LowCardinality(String),
    `source_row_hash` FixedString(64),
    `manifest_id` String,
    `source_fetched_at` DateTime64(3, 'UTC'),
    `ingested_at` DateTime64(3, 'UTC'),
    `revision` UInt64
)
ENGINE = ReplacingMergeTree(revision)
PARTITION BY toYYYYMM(trade_date)
ORDER BY (exchange, symbol, bar_start)
SETTINGS storage_policy = 'history_cold';

CREATE VIEW IF NOT EXISTS m1_eastmoney.stock_kline_1d_hfq_current AS
SELECT * FROM m1_eastmoney.stock_kline_1d_hfq FINAL;

CREATE TABLE IF NOT EXISTS m1_eastmoney.stock_kline_1w_none
(
    `source` LowCardinality(String),
    `source_dataset_id` LowCardinality(String),
    `asset_class` LowCardinality(String),
    `exchange` LowCardinality(String),
    `symbol` String,
    `provider_security_id` String,
    `bar_period` LowCardinality(String),
    `interval_minutes` Nullable(UInt16),
    `adjustment` LowCardinality(String),
    `trade_date` Date,
    `bar_start` DateTime64(3, 'Asia/Shanghai'),
    `provider_bar_time` String,
    `open` Decimal(24, 8),
    `high` Decimal(24, 8),
    `low` Decimal(24, 8),
    `close` Decimal(24, 8),
    `volume` Decimal(38, 6),
    `amount` Decimal(38, 6),
    `amplitude_pct` Nullable(Decimal(20, 8)),
    `change_pct` Nullable(Decimal(20, 8)),
    `change_amount` Nullable(Decimal(24, 8)),
    `turnover_pct` Nullable(Decimal(20, 8)),
    `pre_close` Nullable(Decimal(24, 8)),
    `volume_unit` LowCardinality(String),
    `amount_unit` LowCardinality(String),
    `is_final` UInt8,
    `quality_status` LowCardinality(String),
    `source_endpoint` String,
    `source_fields_version` LowCardinality(String),
    `source_row_hash` FixedString(64),
    `manifest_id` String,
    `source_fetched_at` DateTime64(3, 'UTC'),
    `ingested_at` DateTime64(3, 'UTC'),
    `revision` UInt64
)
ENGINE = ReplacingMergeTree(revision)
PARTITION BY toYYYYMM(trade_date)
ORDER BY (exchange, symbol, bar_start)
SETTINGS storage_policy = 'history_cold';

CREATE VIEW IF NOT EXISTS m1_eastmoney.stock_kline_1w_none_current AS
SELECT * FROM m1_eastmoney.stock_kline_1w_none FINAL;

CREATE TABLE IF NOT EXISTS m1_eastmoney.stock_kline_1w_qfq
(
    `source` LowCardinality(String),
    `source_dataset_id` LowCardinality(String),
    `asset_class` LowCardinality(String),
    `exchange` LowCardinality(String),
    `symbol` String,
    `provider_security_id` String,
    `bar_period` LowCardinality(String),
    `interval_minutes` Nullable(UInt16),
    `adjustment` LowCardinality(String),
    `trade_date` Date,
    `bar_start` DateTime64(3, 'Asia/Shanghai'),
    `provider_bar_time` String,
    `open` Decimal(24, 8),
    `high` Decimal(24, 8),
    `low` Decimal(24, 8),
    `close` Decimal(24, 8),
    `volume` Decimal(38, 6),
    `amount` Decimal(38, 6),
    `amplitude_pct` Nullable(Decimal(20, 8)),
    `change_pct` Nullable(Decimal(20, 8)),
    `change_amount` Nullable(Decimal(24, 8)),
    `turnover_pct` Nullable(Decimal(20, 8)),
    `pre_close` Nullable(Decimal(24, 8)),
    `volume_unit` LowCardinality(String),
    `amount_unit` LowCardinality(String),
    `is_final` UInt8,
    `quality_status` LowCardinality(String),
    `source_endpoint` String,
    `source_fields_version` LowCardinality(String),
    `source_row_hash` FixedString(64),
    `manifest_id` String,
    `source_fetched_at` DateTime64(3, 'UTC'),
    `ingested_at` DateTime64(3, 'UTC'),
    `revision` UInt64
)
ENGINE = ReplacingMergeTree(revision)
PARTITION BY toYYYYMM(trade_date)
ORDER BY (exchange, symbol, bar_start)
SETTINGS storage_policy = 'history_cold';

CREATE VIEW IF NOT EXISTS m1_eastmoney.stock_kline_1w_qfq_current AS
SELECT * FROM m1_eastmoney.stock_kline_1w_qfq FINAL;

CREATE TABLE IF NOT EXISTS m1_eastmoney.stock_kline_1w_hfq
(
    `source` LowCardinality(String),
    `source_dataset_id` LowCardinality(String),
    `asset_class` LowCardinality(String),
    `exchange` LowCardinality(String),
    `symbol` String,
    `provider_security_id` String,
    `bar_period` LowCardinality(String),
    `interval_minutes` Nullable(UInt16),
    `adjustment` LowCardinality(String),
    `trade_date` Date,
    `bar_start` DateTime64(3, 'Asia/Shanghai'),
    `provider_bar_time` String,
    `open` Decimal(24, 8),
    `high` Decimal(24, 8),
    `low` Decimal(24, 8),
    `close` Decimal(24, 8),
    `volume` Decimal(38, 6),
    `amount` Decimal(38, 6),
    `amplitude_pct` Nullable(Decimal(20, 8)),
    `change_pct` Nullable(Decimal(20, 8)),
    `change_amount` Nullable(Decimal(24, 8)),
    `turnover_pct` Nullable(Decimal(20, 8)),
    `pre_close` Nullable(Decimal(24, 8)),
    `volume_unit` LowCardinality(String),
    `amount_unit` LowCardinality(String),
    `is_final` UInt8,
    `quality_status` LowCardinality(String),
    `source_endpoint` String,
    `source_fields_version` LowCardinality(String),
    `source_row_hash` FixedString(64),
    `manifest_id` String,
    `source_fetched_at` DateTime64(3, 'UTC'),
    `ingested_at` DateTime64(3, 'UTC'),
    `revision` UInt64
)
ENGINE = ReplacingMergeTree(revision)
PARTITION BY toYYYYMM(trade_date)
ORDER BY (exchange, symbol, bar_start)
SETTINGS storage_policy = 'history_cold';

CREATE VIEW IF NOT EXISTS m1_eastmoney.stock_kline_1w_hfq_current AS
SELECT * FROM m1_eastmoney.stock_kline_1w_hfq FINAL;

CREATE TABLE IF NOT EXISTS m1_eastmoney.stock_kline_1mo_none
(
    `source` LowCardinality(String),
    `source_dataset_id` LowCardinality(String),
    `asset_class` LowCardinality(String),
    `exchange` LowCardinality(String),
    `symbol` String,
    `provider_security_id` String,
    `bar_period` LowCardinality(String),
    `interval_minutes` Nullable(UInt16),
    `adjustment` LowCardinality(String),
    `trade_date` Date,
    `bar_start` DateTime64(3, 'Asia/Shanghai'),
    `provider_bar_time` String,
    `open` Decimal(24, 8),
    `high` Decimal(24, 8),
    `low` Decimal(24, 8),
    `close` Decimal(24, 8),
    `volume` Decimal(38, 6),
    `amount` Decimal(38, 6),
    `amplitude_pct` Nullable(Decimal(20, 8)),
    `change_pct` Nullable(Decimal(20, 8)),
    `change_amount` Nullable(Decimal(24, 8)),
    `turnover_pct` Nullable(Decimal(20, 8)),
    `pre_close` Nullable(Decimal(24, 8)),
    `volume_unit` LowCardinality(String),
    `amount_unit` LowCardinality(String),
    `is_final` UInt8,
    `quality_status` LowCardinality(String),
    `source_endpoint` String,
    `source_fields_version` LowCardinality(String),
    `source_row_hash` FixedString(64),
    `manifest_id` String,
    `source_fetched_at` DateTime64(3, 'UTC'),
    `ingested_at` DateTime64(3, 'UTC'),
    `revision` UInt64
)
ENGINE = ReplacingMergeTree(revision)
PARTITION BY toYYYYMM(trade_date)
ORDER BY (exchange, symbol, bar_start)
SETTINGS storage_policy = 'history_cold';

CREATE VIEW IF NOT EXISTS m1_eastmoney.stock_kline_1mo_none_current AS
SELECT * FROM m1_eastmoney.stock_kline_1mo_none FINAL;

CREATE TABLE IF NOT EXISTS m1_eastmoney.stock_kline_1mo_qfq
(
    `source` LowCardinality(String),
    `source_dataset_id` LowCardinality(String),
    `asset_class` LowCardinality(String),
    `exchange` LowCardinality(String),
    `symbol` String,
    `provider_security_id` String,
    `bar_period` LowCardinality(String),
    `interval_minutes` Nullable(UInt16),
    `adjustment` LowCardinality(String),
    `trade_date` Date,
    `bar_start` DateTime64(3, 'Asia/Shanghai'),
    `provider_bar_time` String,
    `open` Decimal(24, 8),
    `high` Decimal(24, 8),
    `low` Decimal(24, 8),
    `close` Decimal(24, 8),
    `volume` Decimal(38, 6),
    `amount` Decimal(38, 6),
    `amplitude_pct` Nullable(Decimal(20, 8)),
    `change_pct` Nullable(Decimal(20, 8)),
    `change_amount` Nullable(Decimal(24, 8)),
    `turnover_pct` Nullable(Decimal(20, 8)),
    `pre_close` Nullable(Decimal(24, 8)),
    `volume_unit` LowCardinality(String),
    `amount_unit` LowCardinality(String),
    `is_final` UInt8,
    `quality_status` LowCardinality(String),
    `source_endpoint` String,
    `source_fields_version` LowCardinality(String),
    `source_row_hash` FixedString(64),
    `manifest_id` String,
    `source_fetched_at` DateTime64(3, 'UTC'),
    `ingested_at` DateTime64(3, 'UTC'),
    `revision` UInt64
)
ENGINE = ReplacingMergeTree(revision)
PARTITION BY toYYYYMM(trade_date)
ORDER BY (exchange, symbol, bar_start)
SETTINGS storage_policy = 'history_cold';

CREATE VIEW IF NOT EXISTS m1_eastmoney.stock_kline_1mo_qfq_current AS
SELECT * FROM m1_eastmoney.stock_kline_1mo_qfq FINAL;

CREATE TABLE IF NOT EXISTS m1_eastmoney.stock_kline_1mo_hfq
(
    `source` LowCardinality(String),
    `source_dataset_id` LowCardinality(String),
    `asset_class` LowCardinality(String),
    `exchange` LowCardinality(String),
    `symbol` String,
    `provider_security_id` String,
    `bar_period` LowCardinality(String),
    `interval_minutes` Nullable(UInt16),
    `adjustment` LowCardinality(String),
    `trade_date` Date,
    `bar_start` DateTime64(3, 'Asia/Shanghai'),
    `provider_bar_time` String,
    `open` Decimal(24, 8),
    `high` Decimal(24, 8),
    `low` Decimal(24, 8),
    `close` Decimal(24, 8),
    `volume` Decimal(38, 6),
    `amount` Decimal(38, 6),
    `amplitude_pct` Nullable(Decimal(20, 8)),
    `change_pct` Nullable(Decimal(20, 8)),
    `change_amount` Nullable(Decimal(24, 8)),
    `turnover_pct` Nullable(Decimal(20, 8)),
    `pre_close` Nullable(Decimal(24, 8)),
    `volume_unit` LowCardinality(String),
    `amount_unit` LowCardinality(String),
    `is_final` UInt8,
    `quality_status` LowCardinality(String),
    `source_endpoint` String,
    `source_fields_version` LowCardinality(String),
    `source_row_hash` FixedString(64),
    `manifest_id` String,
    `source_fetched_at` DateTime64(3, 'UTC'),
    `ingested_at` DateTime64(3, 'UTC'),
    `revision` UInt64
)
ENGINE = ReplacingMergeTree(revision)
PARTITION BY toYYYYMM(trade_date)
ORDER BY (exchange, symbol, bar_start)
SETTINGS storage_policy = 'history_cold';

CREATE VIEW IF NOT EXISTS m1_eastmoney.stock_kline_1mo_hfq_current AS
SELECT * FROM m1_eastmoney.stock_kline_1mo_hfq FINAL;
