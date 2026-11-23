# Linux deployment checklist

This directory is a reviewed template, not evidence that the service is deployed.

1. Create the dedicated `historical/qmt_kline/api/.venv` with Python 3.12. Do not
   install API dependencies into the running importer venv.
2. Install `historical/qmt_kline/api/requirements.txt` into that dedicated venv.
3. Copy `example.env` to the existing root-owned K-line environment location and retain its ClickHouse settings.
4. Substitute the absolute credential path in `qmt-kline-api.service.in`; keep the password in `LoadCredential`.
5. Install and start the service only after a read-only preflight succeeds.
6. Follow [../ACCEPTANCE_PLAN.md](../ACCEPTANCE_PLAN.md): verify `active`,
   `enabled`, loopback ClickHouse access, internal-only `192.168.251.1:8087`
   listening, firewall scope, and real holding-symbol queries with full pagination.

The service must run one worker because tokens are process-local. Deployment must not
alter the six K-line tables, importer timer, backfill jobs or the existing trade-record API.
Holding-symbol collection may continue while this read-only service runs; only
already published current rows are queryable.
