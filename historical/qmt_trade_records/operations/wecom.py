"""Trade-record notifications; no dependency on the K-line pipeline."""
import json
import urllib.request
from urllib.parse import parse_qs, urlparse

ENV_KEY = "QMT_TRADE_RECORDS_WECOM_WEBHOOK_URL"


def send_wecom(url, content):
    parsed = urlparse(url)
    if (parsed.scheme != "https" or parsed.netloc != "qyapi.weixin.qq.com"
            or parsed.path != "/cgi-bin/webhook/send"
            or not parse_qs(parsed.query).get("key") or parsed.fragment):
        raise ValueError("Invalid WeCom endpoint")
    payload = json.dumps({"msgtype": "text", "text": {"content": content}},
                         ensure_ascii=False).encode("utf-8")
    request = urllib.request.Request(url, data=payload,
                                     headers={"Content-Type": "application/json"}, method="POST")
    with urllib.request.urlopen(request, timeout=5) as response:
        result = json.loads(response.read())
    if result.get("errcode") != 0:
        raise RuntimeError("WeCom rejected notification")


def notify(environ, message, *, sender=None):
    url = environ.get(ENV_KEY, "").strip()
    if not url:
        print("QMT_TRADE_RECORDS_WECOM_NOT_CONFIGURED", flush=True)
        return False
    try:
        (sender or send_wecom)(url, "【QMT交易记录】\n" + message)
    except Exception as exc:
        # Never emit exception text: HTTP errors can contain the secret URL.
        print("QMT_TRADE_RECORDS_WECOM_FAILED error_type=" + type(exc).__name__, flush=True)
        return False
    print("QMT_TRADE_RECORDS_WECOM_SENT", flush=True)
    return True
