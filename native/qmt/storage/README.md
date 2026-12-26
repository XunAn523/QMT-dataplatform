# Native asynchronous storage

The C++20 `Journal` shares admission, framing, replay and acknowledgement
rules across both platforms. `platform_io.hpp` selects Windows overlapped I/O
with IOCP or Linux io_uring. `qmt-storage-probe --version` reports the build
identity and selected backend. A live journal must also pass runtime checks.

## Standalone verification from the repository root

Use CMake 3.24 or newer. The independent build verifies its pinned rigtorp and
JSON sources and licenses. It requires neither SQLite, Boost nor mpdecimal.
The full application build retains its separate dependency checks.

### Windows

Run from an x64 Visual Studio development shell with Ninja and use a fresh directory.

```powershell
$run = Join-Path $env:TEMP ("qmt-" + [guid]::NewGuid().ToString("N"))
cmake -S native/qmt/storage -B "$run/build" -G Ninja -DCMAKE_BUILD_TYPE=Release
cmake --build "$run/build"
& "$run/build/qmt-storage-probe.exe" --version
& "$run/build/qmt-storage-tests.exe" "$run/shared"
```

### Linux

Use a local filesystem with native preallocation, file locking, file and
directory fsync. For WSL, choose the distribution's Linux filesystem for both
build and test output. Install OpenSSL development files and Linux UAPI
headers with io_uring support. This implementation uses the kernel ABI directly
via `io_uring_setup`, `io_uring_register`, `io_uring_enter` and mapped queues.
It requires no liburing library. Live initialization probes support for
WRITE, FSYNC and ASYNC_CANCEL on each ring. A denial or missing capability
prevents that live open. The implementation never silently switches to
synchronous endpoint I/O.

```sh
set -eu
run=$(mktemp -d)
cmake -S native/qmt/storage -B "$run/build" -DCMAKE_BUILD_TYPE=Release
cmake --build "$run/build" --parallel 2
"$run/build/qmt-storage-probe" --version
"$run/build/qmt-linux-storage-tests" "$run"
"$run/build/qmt-storage-tests" "$run/shared"
ctest --test-dir "$run/build" --output-on-failure
```

`qmt-linux-storage-tests` creates an isolated subdirectory, prints the
kernel release, filesystem magic and test path, and leaves evidence there.
The same executable is registered with CTest as `linux-storage-contracts`.
Exit code 77 indicates unavailable io_uring support and leaves Linux
qualification incomplete. A live I/O failure also fails the tests.
Linux cases exercise offline integrity checks, bounded write chunks,
cancellation, a blocked checkpoint path, write completions on a read-only
file, and process exits at nine points from before the data write to before
the ACK. Each exit test starts with an acknowledged prefix. Recovery verifies
it and safely resolves a lost response or rejects a live open with an
unconfirmed tail.

## Execution and durability

The JSONL probe is for administration and tests. Business callers use
`Endpoint` directly. Create and close the journal on a management or storage
thread. Initialize and pre-touch memory before source readiness. One thread
owns both submission and polling for each endpoint. Supported producer counts
are 1, 2, 4 and 8. Total item, byte and pool budgets are divided between
endpoints. A valid configuration must fit the largest payload after reserving
control capacity.

`Admission::Accepted` confirms a copy into bounded, volatile storage.
`Completion` carries the eventual result. Endpoint calls never wait on
filesystem I/O. With `try_read`, keep the destination alive until completion
or until failed shutdown joins all I/O. Recovery, preallocation, reads and
directory synchronization run on management or storage workers.

Records use explicit little-endian fields, SHA-256 payload and frame checksums,
and versioned headers and trailers. Each commit group finishes all writes,
including short-write retries, before the flush worker starts. On Windows the
worker flushes the segment, writes the alternate checkpoint and flushes that
file. On Linux a separate ring issues the data fsync, checkpoint write and
checkpoint fsync. The worker also fsyncs the containing directory after each
file fsync. Only then can the journal issue a durable ACK. Cancellation
drains submitted I/O before buffers can be reused. A retry with the same
committed ID and content returns its original position. Conflicting content
is rejected. A retry while the identical operation is pending may return
`Unknown`.

The process holds an exclusive file lock. Reopening validates the complete
committed prefix, sequence, identities and checksums, then repeats the
data and checkpoint barriers. A valid checkpoint may contain a lost-ACK
operation. Nonzero tails beyond it block live writes. `Options::recovery_only`
provides exclusive inspection of the verified prefix without opening live
rings or accepting requests. This mode may create lock and initialization
files and re-flush existing files. It does not repair corrupt checkpoints,
truncate tails or promote unconfirmed data.

Default bounds are 256 MiB of retained segment files and 65,536 indexed records.
Options may adjust file quota and configure up to 1,000,000 index entries.
These limits apply to storage. They do not limit the number of stocks.
The journal reports exhaustion and never silently evicts records. Sustained
operation requires an explicit retention and archive handoff policy.
A local durable ACK covers one journal. Process-exit tests alone cannot
establish power-loss durability, target SSD performance or cross-host recovery.
