# QMT K-line internal read-only API

This service exposes the six current-state ClickHouse K-line tables through an
internal HTTP API. It is deliberately separate from collection, delivery and
import: startup and requests never create tables, write ClickHouse, run QMT or
publish ACK files.

The API follows the deployed trade-record API conventions:

- internal IPv4 binding only, no login or API key;
- fixed SELECT statements with typed ClickHouse parameters and `readonly=1`;
- decimal prices and amounts are returned as strings;
- keyset pagination, 30-minute in-process snapshot tokens, one worker;
- `/health/live`, `/health/ready`, and an exported OpenAPI document.

Prefix: `/api/qmt-kline/v1`.

| Path | Purpose |
|---|---|
| `GET /routes` | List the 18 supported period/adjustment routes |
| `GET /symbols/{symbol}/bars` | Query bars by period, adjustment and date range |
| `GET /symbols/{symbol}/bars/detail` | Query one exact Shanghai-time bar |

The list endpoint requires `period`, `adjustment`, `date_from`, and `date_to`.
Periods are `1m`, `5m`, `15m`, `30m`, `1h`, `1d`; adjustments are `none`,
`qfq`, `hfq`. A range may contain up to 366 days. The default limit is 200 and
the maximum is 1000. Follow `meta.next_cursor` with exactly the same request
conditions until it is null.

`coverage` reports only stored row counts by day. An omitted date means this
symbol/route has no current rows in that date range; it does **not** distinguish
a non-trading day, suspension, missing collection or an unfinished backfill.

See [CALLER_GUIDE.md](CALLER_GUIDE.md) for the shareable Chinese caller manual
and [USER_GUIDE.md](USER_GUIDE.md) for the concise response semantics. The service
was deployed to the internal Linux host and accepted with a real holding symbol
on 2026-09-11; see [DEPLOYMENT_STATUS.md](DEPLOYMENT_STATUS.md). The original
acceptance gates remain in [ACCEPTANCE_PLAN.md](ACCEPTANCE_PLAN.md). Unfinished
holding collection does not block the API because only published current rows
are exposed.

## Local commands

```bash
python3.12 -m venv historical/qmt_kline/api/.venv
historical/qmt_kline/api/.venv/bin/python -m pip install -r historical/qmt_kline/api/requirements-test.txt
historical/qmt_kline/api/.venv/bin/python -m pytest historical/qmt_kline/api/tests -q
historical/qmt_kline/api/.venv/bin/python -m historical.qmt_kline.api.export_contract
```

Runtime variables are `QMT_KLINE_API_HOST` (default `127.0.0.1`),
`QMT_KLINE_API_PORT` (default `8087`), `CLICKHOUSE_URL`,
`CLICKHOUSE_DATABASE`, `CLICKHOUSE_USER`, and either `CLICKHOUSE_PASSWORD` or a
systemd `clickhouse_password` credential.

Production uses this dedicated API venv; do not install these dependencies into
the existing K-line importer venv while collection is running.
