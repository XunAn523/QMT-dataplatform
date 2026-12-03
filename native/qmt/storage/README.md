# Native asynchronous storage (AS1)

Windows C++20 foundation: bounded per-producer SPSC requests/completions,
preallocated payload storage, immutable records, overlapped writes with IOCP,
and a dedicated durability worker. The existing live runtime is not switched
to this component until AS3/AS4. Linux is an AS7 adapter, currently unavailable.

```powershell
cmake -S native/qmt/storage -B build/native-storage-windows-release -G "Visual Studio 17 2022" -A x64
cmake --build build/native-storage-windows-release --config Release --parallel 1
.venv/Scripts/python.exe verification/native/async_storage/as1.py --output verification/native/reports/<fresh-attempt>
```

The independent build verifies its pinned rigtorp and JSON sources/licenses.
It has no SQLite, Boost or mpdecimal dependency. The full application build
continues to verify its own dependencies. `qmt-storage-probe` is an admin/test
JSONL tool; its line protocol is not the business hot-path interface.

`Journal` initialization and shutdown belong to a management/storage thread.
Initialize and pre-touch all memory before source readiness. Each `Endpoint`
has exactly one caller thread owning both `try_append` and `try_poll`; multiple
callers get distinct endpoints. Supported producer counts are 1, 2, 4 or 8.
The total item/byte/pool budgets are divided between them. Reject configurations
whose maximum data request cannot fit after reserving control capacity.

`Admission::Accepted` only confirms volatile memory admission. Durable results
arrive later as `Completion`; no endpoint call waits for filesystem I/O.
Payloads are copied into owned preallocated memory before admission succeeds.
`try_read` requires the caller's destination buffer to remain alive until its
completion or until failed service shutdown has joined all I/O.

Records have explicit little-endian fields, SHA-256 payload/frame checksums,
and versioned headers/trailers. A commit group completes data writes, flushes
the data file, writes/flushed the alternate checkpoint slot, then acknowledges.
Short writes are completed before flushing. IOCP packets, including packets for
synchronous successes, are consumed once; cancellation drains outstanding I/O
before releasing the buffers. Identical committed request identities reconcile
to the existing position; conflicting content is rejected. An identical pending
retry returns unknown until the original operation is committed.

The process owns an exclusive file lock. Reopen checks the complete acknowledged
prefix, sequence, identities and checksums, then re-confirms data/checkpoint
barriers. A valid checkpoint can include an operation whose ACK was lost.
Nonzero tails beyond the checkpoint are retained: live append refuses to start.
`Options::recovery_only` exposes the verified prefix for offline reconciliation,
without promoting that tail or accepting new requests. Corrupt checkpoints or
acknowledged records fail closed. Automatic repair/truncation is not provided.

Default retained-file and in-memory index bounds are 256 MiB and 65,536 records;
explicit options can change the file quota and configure up to 1,000,000 index
entries. Exhaustion is reported, never silently evicted. Retention and archive
handoff must be implemented before a sustained production cutover; these bounds
are storage quotas, not a stock-count limit. Physical power-loss durability is
not qualified by the current process-crash tests.
