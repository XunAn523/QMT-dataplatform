CREATE TABLE IF NOT EXISTS {database}.{table}
(
    batch_id FixedString(64),
    trading_day Date32,
    seq UInt64,
    ordinal UInt32,
    content_sha256 FixedString(64),
    payload String CODEC(ZSTD)
)
ENGINE = MergeTree
PARTITION BY toYYYYMM(trading_day)
ORDER BY (batch_id, seq, ordinal)
