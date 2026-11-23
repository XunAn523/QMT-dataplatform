import pytest

from historical.qmt_trade_records.operations import wecom
from historical.qmt_trade_records.delivery import windows_daily_pipeline as pipeline


def test_notification_failure_is_nonfatal_and_redacted(capsys):
    def fail(*args):
        raise RuntimeError("secret-url")
    assert not wecom.notify({wecom.ENV_KEY: "secret-url"}, "test", sender=fail)
    output = capsys.readouterr().out
    assert "WECOM_FAILED" in output and "secret-url" not in output


def test_notification_success_has_trade_records_prefix():
    sent = []
    assert wecom.notify({wecom.ENV_KEY: "url"}, "测试", sender=lambda *args: sent.append(args))
    assert sent == [("url", "【QMT交易记录】\n测试")]


def test_missing_configuration_is_nonfatal():
    assert not wecom.notify({}, "test")


def test_reject_untrusted_endpoint():
    with pytest.raises(ValueError):
        wecom.send_wecom("https://example.com/cgi-bin/webhook/send?key=secret", "x")


def test_api_error_is_not_success(monkeypatch):
    class Response:
        def __enter__(self): return self
        def __exit__(self, *args): pass
        def read(self): return b'{"errcode":93000}'
    monkeypatch.setattr(wecom.urllib.request, "urlopen", lambda *a, **k: Response())
    with pytest.raises(RuntimeError):
        wecom.send_wecom("https://qyapi.weixin.qq.com/cgi-bin/webhook/send?key=test", "x")


@pytest.mark.parametrize("complete", [True, False])
def test_pipeline_terminal_notifications(tmp_path, monkeypatch, complete):
    sent = []
    monkeypatch.setattr(pipeline, "notify", lambda env, message: sent.append(message))
    monkeypatch.setattr(pipeline, "config_from_environment", lambda env: object())
    monkeypatch.setattr(pipeline, "ack_root_from_environment", lambda env: "/acks")
    monkeypatch.setattr(pipeline, "_all_acknowledged", lambda *a: complete)
    monkeypatch.setattr(pipeline, "run_pipeline", lambda *a, **k: {
        "accounts": [{"account_id": "12345678", "status": "READY", "run_id": "run", "orders": 0, "trades": 0}]})
    if complete:
        receipt = tmp_path / "acknowledged/account_id=12345678/trade_date=20260904/run.json"
        receipt.parent.mkdir(parents=True)
        receipt.write_text("{}")
    assert pipeline.main(["--queue-root", str(tmp_path), "--account-id", "12345678", "--trade-date", "20260904"], environ={}) == (0 if complete else 1)
    assert len(sent) == 2
    assert ("全部入库成功" if complete else "处理超时") in sent[-1]
    assert "12345678" not in sent[-1] and "5678" in sent[-1]


def test_configuration_exception_notifies(monkeypatch):
    sent = []
    def fail(env): raise ValueError("secret")
    monkeypatch.setattr(pipeline, "config_from_environment", fail)
    monkeypatch.setattr(pipeline, "notify", lambda env, message: sent.append(message))
    assert pipeline.main(["--account-id", "1234"], environ={}) == 2
    assert len(sent) == 1 and "异常失败" in sent[0] and "secret" not in sent[0]
