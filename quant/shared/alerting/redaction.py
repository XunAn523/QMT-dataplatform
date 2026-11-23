"""Secret and sensitive-value redaction for alert payloads and logs."""

from __future__ import annotations

import re
from typing import Any, Mapping

_SENSITIVE_NAME = re.compile(
    r"(?:password|passwd|secret|token|authorization|cookie|webhook|access[_-]?key|robot[_-]?key|api[_-]?key|private[_-]?key)$",
    re.IGNORECASE,
)
_URL_KEY = re.compile(r"([?&](?:key|token|access_token)=)[^&\s]+", re.IGNORECASE)
_BEARER = re.compile(r"(?i)\bBearer\s+[A-Za-z0-9._~+\-/]+=*")
_URI_USERINFO = re.compile(
    r"(?i)(\b[a-z][a-z0-9+.-]*://[^/@\s:]*:)[^@\s]+(?=@)"
)
_SECRET_ASSIGNMENT = re.compile(
    r"(?i)\b("
    r"password|passwd|pwd|secret|token|access[_-]?token|"
    r"sasl[._-]?password|api[_-]?key|private[_-]?key"
    r")(\s*[:=]\s*)(\"[^\"]*\"|'[^']*'|[^\s,;&]+)"
)
_AUTHORIZATION_ASSIGNMENT = re.compile(
    r"(?i)\b(authorization)(\s*[:=]\s*)([^\r\n,;]+)"
)


def redact_text(value: str) -> str:
    value = _URI_USERINFO.sub(r"\1***", value)
    value = _URL_KEY.sub(r"\1***", value)
    value = _BEARER.sub("Bearer ***", value)
    value = _SECRET_ASSIGNMENT.sub(r"\1\2***", value)
    return _AUTHORIZATION_ASSIGNMENT.sub(r"\1\2***", value)


def redact(value: Any) -> Any:
    if isinstance(value, Mapping):
        result: dict[str, Any] = {}
        for key, item in value.items():
            name = str(key)
            result[name] = "***" if _SENSITIVE_NAME.search(name) else redact(item)
        return result
    if isinstance(value, (list, tuple, set, frozenset)):
        return [redact(item) for item in value]
    if isinstance(value, str):
        return redact_text(value)
    if value is None or isinstance(value, (bool, int, float)):
        return value
    return redact_text(str(value))


def safe_exception(exc: BaseException) -> str:
    return redact_text(f"{type(exc).__name__}: {exc}")
