"""Settings: where they come from, and what they build. No servers needed."""

from __future__ import annotations

from pathlib import Path
from typing import Any

import pytest

from examples.loans import settings as settings_module
from examples.loans.settings import LoansSettings, SettingsError, load_settings


@pytest.fixture(autouse=True)
def clean_env(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    monkeypatch.chdir(tmp_path)  # .env files are read from the current directory
    for name in list(__import__("os").environ):
        if name.startswith("LOANS_"):
            monkeypatch.delenv(name)


def test_from_environment(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("LOANS_HUB_URL", "nats://hub:4222")
    monkeypatch.setenv("LOANS_PREFIX", "books")
    monkeypatch.setenv("LOANS_MONITOR_INTERVAL", "60")
    settings = load_settings()
    assert (settings.hub_url, settings.prefix, settings.monitor_interval) == (
        "nats://hub:4222",
        "books",
        60.0,
    )
    assert (settings.actor, settings.request_timeout, settings.database_url) == (
        "operator",
        10.0,
        None,
    )


def test_from_env_file_with_variables_winning(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    (tmp_path / ".env").write_text("LOANS_HUB_URL=amqp://from-file/\nLOANS_ACTOR=alice\n")
    assert load_settings().hub_url == "amqp://from-file/"
    monkeypatch.setenv("LOANS_ACTOR", "bob")
    settings = load_settings()
    assert (settings.hub_url, settings.actor) == ("amqp://from-file/", "bob")


def test_passwords_reach_the_url_helpers(monkeypatch: pytest.MonkeyPatch) -> None:
    calls: dict[str, tuple[str, dict[str, Any]]] = {}
    monkeypatch.setattr(
        settings_module, "transport_from_url", lambda url, **kw: calls.setdefault("hub", (url, kw))
    )
    monkeypatch.setattr(
        settings_module, "storage_from_url", lambda url, **kw: calls.setdefault("db", (url, kw))
    )
    monkeypatch.setenv("LOANS_HUB_URL", "amqp://loans@mq/")
    monkeypatch.setenv("LOANS_HUB_PASSWORD", "hub-secret")
    monkeypatch.setenv("LOANS_DATABASE_URL", "postgresql://loans@db/app")
    monkeypatch.setenv("LOANS_DATABASE_PASSWORD", "db-secret")
    settings = load_settings()
    settings.make_transport()
    settings.make_storage()
    assert calls == {
        "hub": ("amqp://loans@mq/", {"password": "hub-secret"}),
        "db": ("postgresql://loans@db/app", {"password": "db-secret"}),
    }
    assert "secret" not in repr(settings)  # passwords are masked in repr and logs


def test_no_password_by_default(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("LOANS_HUB_URL", "memory://settings-test")
    assert load_settings().make_transport().describe()  # builds without a password


def test_storage_needs_a_database_url(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("LOANS_HUB_URL", "memory://settings-test")
    with pytest.raises(SettingsError, match="LOANS_DATABASE_URL"):
        load_settings().make_storage()


def test_missing_hub_url() -> None:
    with pytest.raises(SettingsError, match="missing setting: LOANS_HUB_URL"):
        load_settings()


def test_bad_value_is_a_settings_error(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("LOANS_HUB_URL", "memory://settings-test")
    monkeypatch.setenv("LOANS_REQUEST_TIMEOUT", "soon")
    with pytest.raises(SettingsError, match="request_timeout"):
        load_settings()


def test_no_setting_changes_today() -> None:
    """The service always uses the real date; only the monitor takes --today."""
    assert not any(
        "today" in name or "date" in name or "clock" in name for name in LoansSettings.model_fields
    )
