CREATE SCHEMA IF NOT EXISTS qmt_trade_records;

CREATE TABLE IF NOT EXISTS qmt_trade_records.orders (
    account_id text NOT NULL,
    account_type text NOT NULL,
    trade_date date NOT NULL,
    exchange_id text NOT NULL,
    instrument_id text NOT NULL,
    order_sys_id text NOT NULL,
    order_ref text NOT NULL,
    order_time time without time zone NOT NULL,
    order_status integer,
    order_submit_status integer,
    direction integer,
    offset_flag integer,
    price_type integer,
    limit_price numeric,
    volume_original numeric,
    volume_traded numeric,
    volume_remaining numeric,
    traded_price numeric,
    trade_amount numeric,
    cancel_amount numeric,
    error_id integer,
    error_message text NOT NULL,
    cancel_info text NOT NULL,
    remark text NOT NULL,
    raw_json jsonb NOT NULL,
    source_run_id text NOT NULL,
    imported_at timestamptz NOT NULL,
    PRIMARY KEY (account_id, trade_date, exchange_id, order_sys_id)
);

CREATE TABLE IF NOT EXISTS qmt_trade_records.trades (
    account_id text NOT NULL,
    account_type text NOT NULL,
    trade_date date NOT NULL,
    exchange_id text NOT NULL,
    instrument_id text NOT NULL,
    trade_id text NOT NULL,
    order_sys_id text NOT NULL,
    order_ref text NOT NULL,
    trade_time time without time zone NOT NULL,
    direction integer,
    offset_flag integer,
    price_type integer,
    price numeric,
    volume numeric,
    trade_amount numeric,
    commission numeric,
    remark text NOT NULL,
    raw_json jsonb NOT NULL,
    source_run_id text NOT NULL,
    imported_at timestamptz NOT NULL,
    PRIMARY KEY (account_id, trade_date, exchange_id, trade_id)
);

CREATE INDEX IF NOT EXISTS orders_instrument_date_idx
    ON qmt_trade_records.orders (instrument_id, trade_date);
CREATE INDEX IF NOT EXISTS trades_instrument_date_idx
    ON qmt_trade_records.trades (instrument_id, trade_date);
CREATE INDEX IF NOT EXISTS trades_order_idx
    ON qmt_trade_records.trades (account_id, trade_date, exchange_id, order_sys_id);

CREATE TABLE IF NOT EXISTS qmt_trade_records.import_runs (
    run_id text PRIMARY KEY,
    account_id text NOT NULL,
    account_type text NOT NULL,
    trade_date date NOT NULL,
    manifest_sha256 text NOT NULL,
    order_rows integer NOT NULL,
    trade_rows integer NOT NULL,
    collected_at timestamptz NOT NULL,
    imported_at timestamptz NOT NULL,
    status text NOT NULL CHECK (status = 'IMPORTED')
);

CREATE UNIQUE INDEX IF NOT EXISTS import_runs_account_date_manifest_idx
    ON qmt_trade_records.import_runs (account_id, trade_date, manifest_sha256);
