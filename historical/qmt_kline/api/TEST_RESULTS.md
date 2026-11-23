# K-line API test results

Date: 2026-09-11

## API suite

Command:

```powershell
./historical/qmt_kline/.venv/Scripts/python.exe -m pytest historical/qmt_kline/api/tests -q
```

Result after the request-log minimization and ClickHouse alias-shadowing
regressions: **28 passed**. Dependency
deprecation warnings are emitted by FastAPI's
TestClient compatibility layer; no API test is skipped or xfailed.

Coverage includes public field projection, lossless Decimal(38,16), Shanghai
timestamps, 18 routes, keyset pagination, cursor binding, snapshot invalidation,
expiry/capacity, details, parameter rejection, method rejection, OpenAPI, bind
address restrictions, ClickHouse configuration validation, typed parameter use,
and the forced `readonly=1` setting.
The suite also verifies that `httpx` and `httpcore` cannot emit complete
ClickHouse request URLs at INFO level.
The production `NO_COMMON_TYPE` failure is covered by requiring the snapshot
projection alias `trade_date_text`, so ClickHouse cannot substitute a String
alias into the Date range predicate.

## Wider K-line regression

The combined pre-existing K-line and new API suites produced **755 passed, 1
skipped, 4 failed**. All four failures are the pre-existing parameterized
`test_windows_runner_execution.py::test_runner_uses_process_exit_not_stderr`
cases: in this environment the spawned Windows process resolved the real package
instead of the temporary stub, consumed the fixture's placeholder value
`QMT_SFTP_REMOTE_ROOT=unused`, and stopped at safe-path validation
(`QMT_SFTP_REMOTE_ROOT must be a safe absolute directory`). None
of the new API files is on that runner path, and the API-only suite remains
green. This result is recorded rather than changing unrelated deployment code
or machine configuration.

`compileall` and `git diff --check` also pass for the implementation.

These are isolated local tests with a fake ClickHouse query client. They are not
evidence of Linux deployment, production ClickHouse compatibility, firewall
scope, Windows internal-network access or real-data performance.
