-- Apply while the import worker is stopped. Existing fees are NOT recomputed.
BEGIN;
CREATE TABLE IF NOT EXISTS qmt_trade_records.fee_rules (
    account_id text NOT NULL,
    exchange_id text NOT NULL CHECK (exchange_id IN ('SH', 'SZ', 'BJ')),
    security_type text NOT NULL CHECK (security_type IN ('STOCK', 'ETF')),
    direction text NOT NULL CHECK (direction IN ('BUY', 'SELL')),
    commission_rate numeric(12,10) NOT NULL CHECK (commission_rate >= 0 AND commission_rate <= 1),
    minimum_commission numeric(24,2) NOT NULL CHECK (minimum_commission >= 0),
    stamp_rate numeric(12,10) NOT NULL CHECK (stamp_rate >= 0 AND stamp_rate <= 1),
    transfer_rate numeric(12,10) NOT NULL CHECK (transfer_rate >= 0 AND transfer_rate <= 1),
    enabled boolean NOT NULL DEFAULT true,
    PRIMARY KEY (account_id, exchange_id, security_type, direction)
);

INSERT INTO qmt_trade_records.fee_rules
(account_id, exchange_id, security_type, direction, commission_rate,
 minimum_commission, stamp_rate, transfer_rate, enabled)
SELECT a.account_id, p.exchange_id, p.security_type, d.direction,
       CASE WHEN p.security_type = 'ETF' THEN 0.00005
            WHEN p.exchange_id = 'BJ' THEN 0.0003
            WHEN a.account_id = '18886101811' THEN 0.00008 ELSE 0.0000854 END,
       5,
       CASE WHEN p.security_type = 'STOCK' AND d.direction = 'SELL' THEN 0.0005 ELSE 0 END,
       CASE WHEN p.security_type = 'STOCK' AND p.exchange_id = 'SH' THEN 0.00001 ELSE 0 END,
       true
FROM (VALUES ('18886101811'), ('18885365763'), ('8885753611'), ('8890018561')) a(account_id)
CROSS JOIN (VALUES ('SH','STOCK'), ('SZ','STOCK'), ('BJ','STOCK'), ('SH','ETF'), ('SZ','ETF')) p(exchange_id,security_type)
CROSS JOIN (VALUES ('BUY'), ('SELL')) d(direction)
ON CONFLICT DO NOTHING;

ALTER TABLE qmt_trade_records.orders ADD COLUMN IF NOT EXISTS commission numeric(24,2);
ALTER TABLE qmt_trade_records.orders ADD COLUMN IF NOT EXISTS stamp_tax numeric(24,2);
ALTER TABLE qmt_trade_records.orders ADD COLUMN IF NOT EXISTS transfer_fee numeric(24,2);
ALTER TABLE qmt_trade_records.trades ADD COLUMN IF NOT EXISTS stamp_tax numeric(24,2);
ALTER TABLE qmt_trade_records.trades ADD COLUMN IF NOT EXISTS transfer_fee numeric(24,2);
COMMENT ON COLUMN qmt_trade_records.trades.commission IS
 'Recalculated allocated commission when stamp_tax/transfer_fee are non-null; legacy rows unchanged.';
COMMIT;
