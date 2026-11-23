from __future__ import annotations

import pytest

from historical.eastmoney_kline.config import ENABLED_ENV, EastmoneyKlineSettings


def test_settings_are_disabled_when_environment_is_missing(monkeypatch) -> None:
    monkeypatch.delenv(ENABLED_ENV, raising=False)

    assert EastmoneyKlineSettings.from_env().enabled is False


@pytest.mark.parametrize("value", ["1", "true", "yes", "on", " TRUE "])
def test_settings_accept_explicit_enabled_values(monkeypatch, value: str) -> None:
    monkeypatch.setenv(ENABLED_ENV, value)

    assert EastmoneyKlineSettings.from_env().enabled is True


@pytest.mark.parametrize("value", ["0", "false", "no", "off", " FALSE ", ""])
def test_settings_accept_explicit_disabled_values(monkeypatch, value: str) -> None:
    monkeypatch.setenv(ENABLED_ENV, value)

    assert EastmoneyKlineSettings.from_env().enabled is False


def test_settings_reject_ambiguous_enabled_value(monkeypatch) -> None:
    monkeypatch.setenv(ENABLED_ENV, "maybe")

    with pytest.raises(ValueError, match=ENABLED_ENV):
        EastmoneyKlineSettings.from_env()
