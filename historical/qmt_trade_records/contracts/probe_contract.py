from __future__ import annotations

import json
import re
from pathlib import Path
from typing import Any, Mapping


PROBE_CONTRACT = "qmt_trade_detail_probe_v1"
DATA_TYPES = ("ACCOUNT", "ORDER", "DEAL")
ACCOUNT_TYPES = {
    "FUTURE",
    "STOCK",
    "CREDIT",
    "HUGANGTONG",
    "SHENGANGTONG",
    "STOCK_OPTION",
}
_ACCOUNT_ID = re.compile(r"^[A-Za-z0-9_-]{1,64}$")


def validate_probe_document(value: Mapping[str, Any]) -> dict[str, Any]:
    if not isinstance(value, Mapping):
        raise ValueError("probe document must be an object")
    if value.get("contract") != PROBE_CONTRACT:
        raise ValueError("probe contract is invalid")

    account_id = value.get("account_id")
    if not isinstance(account_id, str) or not _ACCOUNT_ID.fullmatch(account_id):
        raise ValueError("account_id is invalid")
    account_type = value.get("account_type")
    if account_type not in ACCOUNT_TYPES:
        raise ValueError("account_type is invalid")
    queries = value.get("queries")
    if not isinstance(queries, Mapping) or set(queries) != set(DATA_TYPES):
        raise ValueError("probe queries must contain ACCOUNT, ORDER, and DEAL")
    for data_type in DATA_TYPES:
        _validate_query(data_type, queries[data_type])
    if queries["ACCOUNT"]["count"] != 1:
        raise ValueError("ACCOUNT query must return exactly one account")
    returned_id = queries["ACCOUNT"]["records"][0].get("m_strAccountID")
    if str(returned_id).strip() != account_id:
        raise ValueError("ACCOUNT query identity does not match injected account")
    return dict(value)


def load_and_validate_probe(path: Path) -> dict[str, Any]:
    with Path(path).open("r", encoding="utf-8") as stream:
        value = json.load(stream)
    return validate_probe_document(value)


def _validate_query(data_type: str, value: Any) -> None:
    if not isinstance(value, Mapping):
        raise ValueError(data_type + " query result must be an object")
    records = value.get("records")
    fields = value.get("fields")
    count = value.get("count")
    if not isinstance(records, list):
        raise ValueError(data_type + " records must be a list")
    if not isinstance(count, int) or isinstance(count, bool) or count != len(records):
        raise ValueError(data_type + " count does not match records")
    if not isinstance(fields, list) or fields != sorted(set(fields)):
        raise ValueError(data_type + " fields must be sorted and unique")
    if any(not isinstance(field, str) or not field.startswith("m_") for field in fields):
        raise ValueError(data_type + " field name is invalid")
    for record in records:
        if not isinstance(record, Mapping):
            raise ValueError(data_type + " record must be an object")
        if any(key not in fields for key in record):
            raise ValueError(data_type + " record contains an undeclared field")
