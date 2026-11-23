# K-line query API design

## Scope

Version 1 serves only the current K-line values already published in the six
`qmt_history_dev.qmt_kline_<period>_raw` tables. It does not expose raw audit
lineage, old revisions, manifests, source files, the ingest ledger or universe
snapshots. It does not infer suspension, trading calendars or collection status
from missing rows.

The service may be deployed while some holding symbols are still being collected.
It reads only rows already published by the existing current-state writer and has
no dependency on a whole-market or whole-holdings completion flag. New published
rows become visible to a new request; an in-progress pagination snapshot is
invalidated instead of silently mixing old and new data.

The public key is `(symbol, period, adjustment, bar_time)`. The physical table is
selected only from the fixed period map; every caller value is sent through a
typed ClickHouse query parameter. Public data fields are an explicit projection.

## Current-state prerequisite

Readiness requires all six tables to be `MergeTree`, carry the
`qmt_current_state_v1` marker, contain every public column, and use
`Decimal(38, 16)` for amount. This deliberately refuses the pre-migration raw
history model where one business key could have multiple audit rows.

## Pagination consistency

Pages are ordered by `bar_time` and use keyset cursors. Before and after each page,
the service computes per-day row counts plus two 64-bit aggregates over key,
revision, content hash and run identity. The first stable result becomes an
in-process snapshot token. Any later change returns 409 `SNAPSHOT_INVALIDATED`.
This detects replacement; it does not retain an old ClickHouse MVCC snapshot.
Tokens expire after 30 minutes and disappear on restart, so production runs one
worker and clients restart pagination after 409 or 410.

## Security and isolation

The API has the same trust boundary as the trade-record API: internal network,
no per-client authentication. The launcher rejects wildcard, public and IPv6 bind
addresses. ClickHouse credentials remain server-side. Every ClickHouse HTTP call
sets `readonly=1`, a bounded execution time and result-row limit. The process has
no ingestion entry point and requires no writable filesystem path.

## Deployment status

Implementation and local isolated tests are complete. Linux installation, real
ClickHouse read-only preflight, internal Windows query, full real-data pagination,
firewall inspection and service activation are separate deployment acceptance
steps and have not yet been claimed. Final functional acceptance uses actual
holding symbols, as specified in [ACCEPTANCE_PLAN.md](ACCEPTANCE_PLAN.md).
