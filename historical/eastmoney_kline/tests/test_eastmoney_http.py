from __future__ import annotations

import json
from datetime import date

import httpx
import pytest

from historical.eastmoney_kline.adapters.eastmoney_http import (
    AccessControlStop,
    AccessPolicy,
    AuthorizationRequired,
    EastmoneyHttpAdapter,
    KlineRequest,
    RetryExhausted,
    SourceRateLimited,
)
from historical.eastmoney_kline.adapters.raw_archive import publish_probe_evidence
from historical.eastmoney_kline import cli as cli_module
from historical.eastmoney_kline.cli import ADJUSTMENTS, PERIODS
from historical.eastmoney_kline.config import ENABLED_ENV


def _policy() -> AccessPolicy:
    return AccessPolicy(
        authorization_status="approved",
        authorization_evidence="compliance-record:TEST-ONLY",
        contact="data-owner@example.invalid",
    )


def _request() -> KlineRequest:
    return KlineRequest("1.600000", "101", "0", date(2026, 1, 1), date(2026, 1, 2))


def _client(handler) -> httpx.Client:
    return httpx.Client(transport=httpx.MockTransport(handler), trust_env=False)


def test_network_is_fail_closed_without_authorization() -> None:
    with pytest.raises(AuthorizationRequired):
        EastmoneyHttpAdapter(AccessPolicy())


def test_unapproved_probe_requires_explicit_risk_acknowledgement() -> None:
    with pytest.raises(AuthorizationRequired):
        EastmoneyHttpAdapter(
            AccessPolicy(
                authorization_status="risk_accepted",
                operation_scope="single_day_probe",
                contact="data-owner@example.invalid",
            )
        )


def test_risk_acknowledgement_only_allows_single_day_probe_scope() -> None:
    policy = AccessPolicy(
        authorization_status="risk_accepted",
        risk_acknowledgement="project-owner accepted unlicensed-source risk on 2026-08-21",
        operation_scope="single_day_probe",
        contact="data-owner@example.invalid",
    )
    adapter = EastmoneyHttpAdapter(
        policy,
        client=_client(lambda _request: httpx.Response(200, json={"rc": 0, "data": {"klines": []}})),
    )
    adapter.close()


def test_success_uses_honest_identity_and_returns_audit_metadata() -> None:
    seen: list[httpx.Request] = []

    def handler(request: httpx.Request) -> httpx.Response:
        seen.append(request)
        return httpx.Response(200, content=json.dumps({"rc": 0, "data": {"klines": []}}).encode())

    with EastmoneyHttpAdapter(_policy(), client=_client(handler), sleep=lambda _s: None) as adapter:
        result = adapter.fetch(_request())

    assert result.attempts == 1
    assert result.response_sha256
    assert result.raw_payload
    assert seen[0].url.host == "push2his.eastmoney.com"
    assert seen[0].headers["user-agent"].startswith("data-platform-eastmoney-kline/")
    assert "cookie" not in seen[0].headers


def test_default_transport_uses_injected_urllib_opener() -> None:
    payload = json.dumps({"rc": 0, "data": {"klines": []}}).encode()

    class FakeResponse:
        status = 200
        headers = {"Content-Type": "application/json"}

        def __enter__(self):
            return self

        def __exit__(self, *_args) -> None:
            pass

        def read(self, limit: int) -> bytes:
            assert limit > len(payload)
            return payload

    class FakeOpener:
        def __init__(self) -> None:
            self.calls = []

        def open(self, http_request, timeout: float):
            self.calls.append((http_request, timeout))
            return FakeResponse()

    opener = FakeOpener()
    with EastmoneyHttpAdapter(_policy(), opener=opener) as adapter:
        result = adapter.fetch(_request())

    assert result.raw_payload == payload
    assert len(opener.calls) == 1
    http_request, timeout = opener.calls[0]
    assert http_request.full_url.startswith("https://push2his.eastmoney.com/")
    assert http_request.get_header("User-agent").startswith("data-platform-eastmoney-kline/")
    assert http_request.get_header("Cookie") is None
    assert timeout == _policy().read_timeout_seconds


@pytest.mark.parametrize("status", [401, 403])
def test_access_control_stops_without_retry(status: int) -> None:
    calls = 0

    def handler(_request: httpx.Request) -> httpx.Response:
        nonlocal calls
        calls += 1
        return httpx.Response(status)

    adapter = EastmoneyHttpAdapter(_policy(), client=_client(handler), sleep=lambda _s: None)
    with pytest.raises(AccessControlStop):
        adapter.fetch(_request())
    with pytest.raises(AccessControlStop):
        adapter.fetch(_request())
    assert calls == 1


def test_429_blocks_instead_of_retrying() -> None:
    calls = 0

    def handler(_request: httpx.Request) -> httpx.Response:
        nonlocal calls
        calls += 1
        return httpx.Response(429, headers={"Retry-After": "120"})

    adapter = EastmoneyHttpAdapter(_policy(), client=_client(handler), sleep=lambda _s: None)
    with pytest.raises(SourceRateLimited, match="120s"):
        adapter.fetch(_request())
    with pytest.raises(SourceRateLimited):
        adapter.fetch(_request())
    assert calls == 1


def test_captcha_content_stops_source() -> None:
    client = _client(lambda _request: httpx.Response(200, text="请完成安全验证码"))
    adapter = EastmoneyHttpAdapter(_policy(), client=client, sleep=lambda _s: None)
    with pytest.raises(AccessControlStop, match="CAPTCHA"):
        adapter.fetch(_request())


def test_request_range_is_bounded() -> None:
    request = KlineRequest("1.600000", "1", "0", date(2026, 1, 1), date(2026, 2, 2))
    with pytest.raises(ValueError, match="31-day"):
        request.as_params()


def test_one_minute_request_uses_proven_full_session_bounds_and_contract() -> None:
    params = KlineRequest(
        "1.688449", "1", "0", date(2026, 8, 20), date(2026, 8, 20)
    ).as_params()

    assert params["beg"] == "20260820093000"
    assert params["end"] == "20260820150000"
    assert params["ut"] == "fa5fd1943c7b386f172d6893dbfba10b"
    assert params["lmt"] == "500"
    assert params["smplmt"] == "460"


def test_five_minute_uses_eight_digit_dates_without_sample_limit() -> None:
    params = KlineRequest(
        "1.688449", "5", "0", date(2026, 8, 20), date(2026, 8, 20)
    ).as_params()

    assert params["beg"] == "20260820"
    assert params["end"] == "20260820"
    assert params["ut"] == "fa5fd1943c7b386f172d6893dbfba10b"
    assert params["lmt"] == "500"
    assert "smplmt" not in params


@pytest.mark.parametrize("klt", ["15", "30", "60", "101", "102", "103"])
def test_aggregated_periods_use_eight_digit_dates_and_contract(klt: str) -> None:
    params = KlineRequest(
        "1.688449", klt, "0", date(2026, 8, 20), date(2026, 8, 20)
    ).as_params()

    assert params["beg"] == "20260820"
    assert params["end"] == "20260820"
    assert params["ut"] == "fa5fd1943c7b386f172d6893dbfba10b"
    assert params["lmt"] == "500"
    assert params["smplmt"] == "460"


def test_daily_request_keeps_date_bounds() -> None:
    params = KlineRequest(
        "1.688449", "101", "0", date(2026, 8, 20), date(2026, 8, 20)
    ).as_params()

    assert params["beg"] == "20260820"
    assert params["end"] == "20260820"


def test_5xx_retries_are_finite() -> None:
    calls = 0

    def handler(_request: httpx.Request) -> httpx.Response:
        nonlocal calls
        calls += 1
        return httpx.Response(503)

    adapter = EastmoneyHttpAdapter(
        _policy(), client=_client(handler), sleep=lambda _s: None, jitter=lambda: 0.0
    )
    with pytest.raises(RetryExhausted, match="retry budget exhausted"):
        adapter.fetch(_request())
    assert calls == 3


def test_remote_protocol_disconnect_uses_finite_retry_budget() -> None:
    calls = 0

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal calls
        calls += 1
        raise httpx.RemoteProtocolError(
            "Server disconnected without sending a response.", request=request
        )

    adapter = EastmoneyHttpAdapter(
        _policy(), client=_client(handler), sleep=lambda _s: None, jitter=lambda: 0.0
    )
    with pytest.raises(RetryExhausted, match="retry budget exhausted"):
        adapter.fetch(_request())
    assert calls == 3


def test_all_requests_share_half_qps_limiter() -> None:
    now = [0.0]
    starts: list[float] = []

    def clock() -> float:
        return now[0]

    def sleep(seconds: float) -> None:
        now[0] += seconds

    def handler(_request: httpx.Request) -> httpx.Response:
        starts.append(now[0])
        return httpx.Response(200, json={"rc": 0, "data": {"klines": []}})

    adapter = EastmoneyHttpAdapter(
        _policy(), client=_client(handler), clock=clock, sleep=sleep
    )
    adapter.fetch(_request())
    adapter.fetch(_request())

    assert starts == [0.0, 2.0]


def test_eight_periods_and_three_adjustments_make_24_combinations() -> None:
    assert len(PERIODS) == 8
    assert len(ADJUSTMENTS) == 3
    assert len(PERIODS) * len(ADJUSTMENTS) == 24


def test_probe_archive_preserves_exact_raw_bytes_and_manifest(tmp_path) -> None:
    payload = json.dumps(
        {
            "rc": 0,
            "data": {
                "klines": [
                    "2026-08-19 15:00,1,2,3,1,4,5,6,7,8,9",
                    "2026-08-20 09:31,1,2,3,1,4,5,6,7,8,9",
                    "2026-08-20 09:32,1,2,3,1,4,5,6,7,8,9",
                ]
            },
        },
        separators=(",", ":"),
    ).encode()
    request = KlineRequest("1.688449", "1", "0", date(2026, 8, 20), date(2026, 8, 20))
    result = EastmoneyHttpAdapter(
        _policy(), client=_client(lambda _request: httpx.Response(200, content=payload))
    ).fetch(request)

    entry = publish_probe_evidence(
        output_root=tmp_path,
        symbol="688449.SH",
        trade_date=date(2026, 8, 20),
        period="1m",
        adjustment="none",
        request=request,
        result=result,
    )

    partition = tmp_path / "2026-08-20" / "688449.SH"
    assert (partition / "1m_none.json").read_bytes() == payload
    manifest = json.loads((partition / "manifest.json").read_text(encoding="utf-8"))
    assert manifest["entries"] == [entry]
    assert entry["target_date_present"] is True
    assert entry["row_count"] == 3
    assert entry["target_row_count"] == 2


def test_single_combination_cli_rejects_empty_target_day(tmp_path, monkeypatch) -> None:
    class FakeAdapter:
        def __init__(self, _policy) -> None:
            pass

        def __enter__(self):
            return self

        def __exit__(self, *_args) -> None:
            pass

        def fetch(self, _request: KlineRequest):
            return object()

    monkeypatch.setattr(cli_module, "EastmoneyHttpAdapter", FakeAdapter)
    monkeypatch.setenv(ENABLED_ENV, "true")
    monkeypatch.setattr(
        cli_module,
        "publish_probe_evidence",
        lambda **_kwargs: {
            "period": "1w",
            "adjustment": "none",
            "row_count": 0,
            "target_row_count": 0,
            "target_date_present": False,
            "observed_dates": [],
        },
    )

    exit_code = cli_module.main(
        [
            "--symbol", "688449.SH",
            "--secid", "1.688449",
            "--klt", "102",
            "--fqt", "0",
            "--begin", "2026-08-21",
            "--end", "2026-08-21",
            "--output-root", str(tmp_path),
            "--authorization-status", "risk_accepted",
            "--risk-acknowledgement", "project owner accepted probe risk",
            "--contact", "data-owner@example.invalid",
        ]
    )

    assert exit_code == 2


def test_all_combination_cli_runs_exactly_24_bounded_requests(tmp_path, monkeypatch) -> None:
    requests: list[KlineRequest] = []

    class FakeAdapter:
        def __init__(self, _policy) -> None:
            pass

        def __enter__(self):
            return self

        def __exit__(self, *_args) -> None:
            pass

        def fetch(self, request: KlineRequest):
            requests.append(request)
            return object()

    def publish(**kwargs):
        return {
            "period": kwargs["period"],
            "adjustment": kwargs["adjustment"],
            "row_count": 1,
            "target_date_present": True,
        }

    monkeypatch.setattr(cli_module, "EastmoneyHttpAdapter", FakeAdapter)
    monkeypatch.setattr(cli_module, "publish_probe_evidence", publish)
    monkeypatch.setenv(ENABLED_ENV, "true")

    exit_code = cli_module.main(
        [
            "--symbol", "688449.SH",
            "--secid", "1.688449",
            "--all-combinations",
            "--begin", "2026-08-20",
            "--end", "2026-08-20",
            "--output-root", str(tmp_path),
            "--authorization-status", "risk_accepted",
            "--risk-acknowledgement", "project owner accepted probe risk",
            "--contact", "data-owner@example.invalid",
        ]
    )

    assert exit_code == 0
    assert len(requests) == 24
    assert {(request.klt, request.fqt) for request in requests} == {
        (klt, fqt) for klt in PERIODS.values() for fqt in ADJUSTMENTS.values()
    }


def test_single_combination_cli_allows_one_day_risk_probe_without_retries(
    tmp_path, monkeypatch
) -> None:
    requests: list[KlineRequest] = []
    policies = []

    class FakeAdapter:
        def __init__(self, policy) -> None:
            policies.append(policy)

        def __enter__(self):
            return self

        def __exit__(self, *_args) -> None:
            pass

        def fetch(self, request: KlineRequest):
            requests.append(request)
            return object()

    monkeypatch.setattr(cli_module, "EastmoneyHttpAdapter", FakeAdapter)
    monkeypatch.setenv(ENABLED_ENV, "true")
    monkeypatch.setattr(
        cli_module,
        "publish_probe_evidence",
        lambda **_kwargs: {
            "period": "1m",
            "adjustment": "none",
            "row_count": 1,
            "target_date_present": True,
        },
    )

    exit_code = cli_module.main(
        [
            "--symbol", "688449.SH",
            "--secid", "1.688449",
            "--klt", "1",
            "--fqt", "0",
            "--begin", "2026-08-20",
            "--end", "2026-08-20",
            "--output-root", str(tmp_path),
            "--authorization-status", "risk_accepted",
            "--risk-acknowledgement", "project owner accepted probe risk",
            "--contact", "data-owner@example.invalid",
            "--max-retries", "0",
        ]
    )

    assert exit_code == 0
    assert len(requests) == 1
    assert policies[0].operation_scope == "single_day_probe"
    assert policies[0].max_retries == 0


def test_cli_is_disabled_before_adapter_creation_by_default(tmp_path, monkeypatch, capsys) -> None:
    class ForbiddenAdapter:
        def __init__(self, _policy) -> None:
            raise AssertionError(f"adapter must not be created while {ENABLED_ENV} is false")

    monkeypatch.delenv(ENABLED_ENV, raising=False)
    monkeypatch.setattr(cli_module, "EastmoneyHttpAdapter", ForbiddenAdapter)

    exit_code = cli_module.main(
        [
            "--symbol", "688449.SH",
            "--secid", "1.688449",
            "--klt", "1",
            "--fqt", "0",
            "--begin", "2026-08-20",
            "--end", "2026-08-20",
            "--output-root", str(tmp_path),
            "--authorization-status", "risk_accepted",
            "--risk-acknowledgement", "project owner accepted probe risk",
            "--contact", "data-owner@example.invalid",
        ]
    )

    assert exit_code == 2
    assert "disabled" in capsys.readouterr().err
    assert list(tmp_path.iterdir()) == []


def test_all_combination_cli_stops_after_wrong_source_date(tmp_path, monkeypatch) -> None:
    requests: list[KlineRequest] = []

    class FakeAdapter:
        def __init__(self, _policy) -> None:
            pass

        def __enter__(self):
            return self

        def __exit__(self, *_args) -> None:
            pass

        def fetch(self, request: KlineRequest):
            requests.append(request)
            return object()

    monkeypatch.setattr(cli_module, "EastmoneyHttpAdapter", FakeAdapter)
    monkeypatch.setenv(ENABLED_ENV, "true")
    monkeypatch.setattr(
        cli_module,
        "publish_probe_evidence",
        lambda **_kwargs: {
            "period": "1m",
            "adjustment": "none",
            "row_count": 1,
            "target_date_present": False,
            "observed_dates": ["2026-08-21"],
        },
    )

    exit_code = cli_module.main(
        [
            "--symbol", "688449.SH",
            "--secid", "1.688449",
            "--all-combinations",
            "--begin", "2026-08-20",
            "--end", "2026-08-20",
            "--output-root", str(tmp_path),
            "--authorization-status", "risk_accepted",
            "--risk-acknowledgement", "project owner accepted probe risk",
            "--contact", "data-owner@example.invalid",
        ]
    )

    assert exit_code == 2
    assert len(requests) == 1
