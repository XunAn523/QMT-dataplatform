from __future__ import annotations

import hashlib
import json
import os
from pathlib import Path

import pytest

from scripts.verify.dispatch_realtime_alert import _canonical, _webhook_url, persist_alert


def test_alert_evidence_is_append_only_and_hash_chained(tmp_path: Path) -> None:
    first = {"observed_at_utc": "2026-09-19T00:00:00+00:00", "unit": "first.service"}
    second = {"observed_at_utc": "2026-09-19T00:01:00+00:00", "unit": "second.service"}
    first_hash = persist_alert(tmp_path, first)
    second_hash = persist_alert(tmp_path, second)
    lines = (tmp_path / "2026-09-19.jsonl").read_text().splitlines()
    assert len(lines) == 2
    first_doc, second_doc = map(json.loads, lines)
    assert first_doc["alert_sha256"] == first_hash
    assert second_doc["previous_alert_sha256"] == first_hash
    chained = dict(second_doc)
    chained.pop("alert_sha256")
    assert hashlib.sha256(_canonical(chained)).hexdigest() == second_hash


def test_webhook_requires_private_file_and_guarded_scheme(tmp_path: Path) -> None:
    path = tmp_path / "webhook"
    path.write_text("https://qyapi.weixin.qq.com/cgi-bin/webhook/send?key=test-only\n")
    path.chmod(0o600)
    assert _webhook_url(path).startswith("https://")
    path.write_text("http://remote.example.invalid/realtime\n")
    with pytest.raises(RuntimeError, match="HTTPS"):
        _webhook_url(path)
    if os.name == "posix":
        path.chmod(0o644)
        with pytest.raises(RuntimeError, match="private"):
            _webhook_url(path)


def test_wecom_sends_only_bounded_allowlisted_summary() -> None:
    from scripts.verify.dispatch_realtime_alert import wecom_payload

    result = wecom_payload({
        "unit": "data-platform-realtime-qmt-source.service",
        "notification_kind": "deployment_test",
        "properties": {"ActiveState": "active", "MainPID": "123", "secret": "DO-NOT-SEND"},
        "journal_tail": ["DO-NOT-SEND"], "token": "DO-NOT-SEND",
    })
    assert result["msgtype"] == "text"
    text = result["text"]["content"]
    assert "not a fault" in text and "ActiveState=active" in text
    assert "DO-NOT-SEND" not in text
    assert len(text.encode()) <= 2048


@pytest.mark.parametrize("response,accepted", [
    (b'{"errcode":0}', True),
    (b'{"errcode":93000,"errmsg":"secret"}', False),
    (b'{"errcode":false}', False),
    (b'{"errcode":"0"}', False),
    (b'{}', False), (b'[]', False), (b'not-json', False), (b'x' * 4097, False),
])
def test_wecom_requires_business_success(monkeypatch, response, accepted) -> None:
    from scripts.verify import dispatch_realtime_alert as alert

    class Response:
        status = 200
        def __enter__(self): return self
        def __exit__(self, *args): return None
        def read(self, limit): return response[:limit]

    class Opener:
        def open(self, request, timeout):
            assert timeout == 5
            assert json.loads(request.data)["msgtype"] == "text"
            return Response()

    monkeypatch.setattr(alert.urllib.request, "build_opener", lambda *args: Opener())
    if accepted:
        alert.deliver_webhook("http://localhost/test", {"unit": "test.service"})
    else:
        with pytest.raises(RuntimeError) as error:
            alert.deliver_webhook("http://localhost/test", {"unit": "test.service"})
        assert "secret" not in str(error.value)


@pytest.mark.parametrize("url", [
    "https://example.invalid/cgi-bin/webhook/send?key=x",
    "https://qyapi.weixin.qq.com/other?key=x",
    "https://qyapi.weixin.qq.com/cgi-bin/webhook/send",
    "https://qyapi.weixin.qq.com/cgi-bin/webhook/send?key=x&key=y",
])
def test_wecom_rejects_unexpected_destination(tmp_path, url) -> None:
    path = tmp_path / "url"
    path.write_text(url)
    path.chmod(0o600)
    with pytest.raises(RuntimeError):
        _webhook_url(path)


def test_webhook_redirects_are_forbidden() -> None:
    from scripts.verify.dispatch_realtime_alert import _NoRedirect

    with pytest.raises(RuntimeError, match="redirects"):
        _NoRedirect().redirect_request(None, None, 302, "", {}, "https://other.invalid")
