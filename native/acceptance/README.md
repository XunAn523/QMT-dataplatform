# Windows AS6 measurement procedure

This directory builds an independent C++20 evidence reader. It uses Windows process accounting and frozen timestamp files. It does not link the server or the trading libraries. Run on the same machine as both builds.

## Prerequisites

1. Build the platform and the frozen baseline separately using the [local deployment instructions](../../docs/architecture/LOCAL_NATIVE_CPP_ACCEPTANCE.md). Keep the previous package and its SHA-256 manifest. The comparison uses the exact frozen baseline source hash registered in [the matrix validator](../qmt/apps/as6_verify.cpp).
2. Build the separate reader using an x64 MSVC environment. Run `cmake -S native/acceptance -B build/as6-evidence` and `cmake --build build/as6-evidence --config Release`.
3. Use an isolated working directory labelled here as `DIR` containing `cases/`. Provide the same local PostgreSQL, ClickHouse, access settings, Mock tape and profile to both processes. Keep credentials outside evidence and source control. The test must never reuse the directory of a live run.
4. Screen the candidate using `qmt-native-run run DIR/cases SECRET REPLAY CONFIG 4 inproc GOLDEN --group=1000` with each of 500, 1000 and 2000 microseconds. Check complete output equality, then record the selection before the matrix.

## Measurement

Run inproc first, then shm. For each backend, execute three pairs in chronological order, old build first. Use `ROUND-BACKEND-SIDE` as the stem, e.g. `1-inproc-old`. Do not overlap benchmark processes. Use default CPU scheduling without pinning on both sides.

- Launch the appropriate `qmt-native-run bench DIR/cases SECRET REPLAY CONFIG 4 BACKEND`. Use `--group=VALUE` only on the candidate when overriding its default. Redirect stdout to `DIR/STEM.json`, stderr to a separate file.
- Immediately run `qmt-evidence observe PID` with the child PID. Redirect its JSON to `DIR/STEM.resources`. This call waits for process exit. A nonzero process status, invalid report, unexpected digest, missing evidence or capacity limit must stop the series.
- Save the byte size of all files in `DIR/cases/RUN` as a single integer in `DIR/STEM.bytes` before recycling the sample. Verify once more with the candidate using `qmt-native-run verify DIR/cases SECRET RUN`. Keep all reports and traces, including `ticks.csv` and candidate `l1-ticks.csv`, in their original case directories.
- For this bounded local procedure only, retire a verified benchmark using `qmt-native-run retire DIR/cases SECRET RUN`. The candidate emits a scratch marker for this path. When using a frozen build without markers, the harness must verify the dedicated scratch path and run ID first, then record the ID in the case's `as6-scratch` file. Never mark an existing live or non-test run. After successful retirement only the benchmark's local Journal segments, checkpoints, lock files and Parquet copy are recyclable. The read-only history API cannot recover a retired run.
- Run `qmt-as6-verify DIR` to compare reports and `qmt-evidence DIR` to recompute all registered quantiles from the QPC traces. Both must exit successfully. Verify package provenance and database storage budgets independently. Preserve failed series intact, and use a new directory after any change.
- To measure a Windows process boundary separately, run `qmt-native-run peer DIR/cases SECRET REPLAY CONFIG 4 shm`. The native reader must reside beside the runner. Its raw samples and handshake logs are under `peer/` in the case. The two-process case has its own distribution and cannot be mixed with the paired SHM matrix.

## Failure checks

The `interrupt` command is available only with the isolated `cases` directory and a golden reference. It exits its own process with code 86 in the durable, pre-publication state. Use `resume` with the same run ID to reconcile a fully written snapshot. Missing or conflicting data must cause recovery to fail. The `faults` command additionally checks corrupt copies. These checks are outside normal latency samples.

To audit PostgreSQL separately, configure the evidence build with `-DQMT_LIBS=<libpq-prefix>`, with `include/libpq-fe.h` and `lib/libpq.lib` under that prefix. Use `qmt-catalog-audit SECRET DIR/summary.json` after successful scratch retirement. This read-only check requires the local PG endpoint and verifies 12 receipts, source identity, output digest, terminal state and durability settings. The reported WAL position is cluster-wide.
