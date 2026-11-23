# Daily packed transport

The November 5 fresh-capture sample spent about 94% of wall time in SFTP
delivery/verification. Each security required 42 file opens, 42 closes, and
28 reads for 14 files. This change packages those exact files into one
deterministic ZIP, uploads it to a unique partial name, reads it back once,
verifies its SHA-256, then renames it to its sealed name. Normal fresh delivery
requires two opens, two closes, one write and one read. Existing archives are
verified and reused, never replaced. A lost rename response is recoverable.

The receiver recognizes `packed_<full-original-bundle-sha>.zip`, validates bounded
members and the original manifest, verifies plan/date/security identity, and
uses the existing `load_bundle` validation. It writes and fsyncs files locally,
then atomically renames the verified directory to the old `sample_<sha24>`
layout. The archive and any incomplete local stages remain evidence. Unsafe or
corrupt archives emit `DAILY_PACKED_REQUIRES_REVIEW`, are not published, and are
not retried until receiver restart. They do not authorize any database writes.

The original bundle hash, delivery state, SQL checks, publication locks,
revision ownership, durable receipts, ACK validation and backpressure remain
unchanged. Old directory-format deliveries remain supported. Already-delivered
Windows states are replayed without uploading. No historical collector module
is modified. Daily capture opts in with `--packed-delivery`; upgrade the Linux
receiver first. No timer is installed.

The rollout scripts are specifically for the existing 2026-11-05 plan, phase
remaining. They export a pinned Git release without changing the live checkout.
Linux gracefully drains daily receivers; Windows uses the existing daily STOP
marker and runner lock, never kills the historical worker. Windows rejects a
different source date because native unfinished long periods cannot be captured
retrospectively. The Windows capture is foreground: keep its terminal open.

Validation includes original bytes and bundle identity, two-open transport,
same-bundle replay, lost rename response, conflicting remote content, ignored
partial upload, malformed/duplicate/traversal/extra members, wrong trading date,
source-content mismatch, interrupted local expansion, and bounded discovery.
Related daily capture, receiver, backpressure, pipeline and replay tests run in
the same validation batch. POSIX-only locking tests still require Linux.

This removes the measured network-round-trip bottleneck. A one-hour full-market
SLA is not established by local tests: measure fresh (not replayed) capture and
final SQL-confirmed ACK throughput after rollout; the target is at least 132
securities/minute over a sustained window. Existing per-stage timings remain on.

## Bounded upload pipeline and ACK snapshots

`--upload-workers 4` enables the remaining-market pipeline. The producer alone
calls the terminal API, under the same per-security historical lock. It seals
the original durable STAGED state before scheduling an upload. Four upload
threads each own an SSH/SFTP connection; none calls the terminal API or deletes
cache. Source capture can overlap uploads. Futures waiting/running plus sources
awaiting final ACK never exceed `--max-inflight` (64 in the rollout). At most
eight uploads are submitted at once. Duplicate symbols are rejected. Existing
DELIVERED states bypass upload; interrupted/uncertain uploads retain the same
STAGED bytes for recovery. Upload channels and the ACK channel have 30-second
operation timeouts. STOP drains submitted work before releasing the runner lock.

The singleton server still writes the individual immutable ACK first. It then
projects those authoritative receipts to an atomic gzip snapshot, flushed after
each receiver batch and on graceful exit. Startup rebuilds from original ACKs,
so a crash before snapshot flush does not lose confirmations. The snapshot
preserves run/date/code/bundle identity, final status, all period table/status
pairs and write classification. It never changes a partial result to verified.
The client validates every entry, bounds compressed/decompressed sizes, caches
confirmations, and checks the usual per-symbol ACK contract. One snapshot read
replaces up to 64 separate ACK reads. Missing or incompatible snapshots cause
the new client to stop before new capture; deploy the receiver first.

The pipeline prints 30-second wall-clock fresh-delivery and final-result rates,
plus queue lengths. Replay counters are separate; early ACK rates can still
include replayed results. End-of-run source delivery is not a claim that every
security passed: inspect review counts and pending ACKs. The one-hour target
remains an operational goal, not a guarantee from synthetic tests. Shared CPU,
disk and network bandwidth can affect both jobs even though historical locks,
source caches and historical data rules are unchanged.

Additional regression coverage exercises capture/upload overlap, connection
thread ownership, capacity, STOP draining, same-day rollover, durable stage
recovery, atomic snapshot failure/rebuild, malformed or mismatched ACKs, and a
complete two-security 12-period capture-to-publication-to-ACK-to-restart flow
against the simulated SQL adapter (24 first-run writes, zero additional writes
on replay, no duplicate keys). The deployment preflight runs the real POSIX
writer/history lock tests on Linux before stopping the existing receiver.

## Continuous receiver

The remaining-market receiver now refills each free worker rather than waiting
for all 32 securities in a batch. It keeps queued and active bundle identities
reserved across discovery scans, serializes different bundles for the same
security, and drains only started work on STOP. The queue is bounded to the
discovery batch plus worker count. New packed deliveries are routed using a
bounded manifest read; their full hash/contents checks and durable expansion
run inside receiver workers before any publication. Routing success alone never
authorizes a write. Invalid sources remain evidence and produce review events.

The receiver coordinator attempts ACK snapshot publication at one-second
intervals, even while another security remains slow. Immutable per-symbol ACKs
are still written first. The rollout uses eight receiver workers; table-level
serialization and the cross-process historical minute lock are unchanged.
Long-period guarded mutations, duplicate checks, pre/post reads, ownership and
unknown-outcome journals remain unchanged. Each timing event includes unpack
preparation time and per-table lock wait/hold times; 30-second receiver summaries
report actual fresh completion rate and active/queued counts.

Tests cover progress beyond a 32-item boundary with a blocked first job,
same-security serialization, periodic coordinator ticks during slow work,
preparation failure before publication, and full validation after lightweight
manifest routing. This receiver release is compatible with the existing
pipeline capture: only Linux needs to switch. Increased concurrency shares host
resources with other jobs; a one-hour full-market completion remains a measured
target rather than an unconditional guarantee.
