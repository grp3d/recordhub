"""Settings for every loans process, from environment variables, files and secrets.

Each process reads the same ``LoansSettings``: environment variables prefixed
``LOANS_`` win over ``.env`` / ``.env.local`` files, and secrets mounted as files in
``/run/secrets`` (Docker, Kubernetes) fill in passwords. recordhub itself reads no
configuration; this is the application's job.
"""

from __future__ import annotations

from collections.abc import Iterator
from contextlib import contextmanager
from pathlib import Path

from pydantic import SecretStr
from pydantic_settings import BaseSettings, SettingsConfigDict

from recordhub import storage_from_url, transport_from_url
from recordhub.storage import Storage
from recordhub.transport import Transport

SECRETS_DIR = Path("/run/secrets")


class LoansSettings(BaseSettings):
    model_config = SettingsConfigDict(
        env_prefix="LOANS_",
        env_file=(".env", ".env.local"),
        # Secrets mounted as files by Docker or Kubernetes, where that directory exists
        # (pydantic-settings warns about a missing one, as on a laptop).
        secrets_dir=SECRETS_DIR if SECRETS_DIR.is_dir() else None,
        extra="ignore",
    )

    hub_url: str
    """Message hub, for example ``amqp://mq:5672/`` or ``nats://nats:4222``. Required:
    separate processes can't share an in-memory hub."""
    hub_password: SecretStr | None = None
    database_url: str | None = None
    """Database, for example ``postgresql://loans@db/app?schema=loans``. Service only."""
    database_password: SecretStr | None = None
    prefix: str = "loans"
    """Namespace on the hub; the service and every client must use the same one."""
    actor: str = "operator"
    """Name recorded on each change made from the command line."""
    request_timeout: float = 10.0
    monitor_interval: float = 86400.0
    """Seconds between monitor runs when it repeats."""

    def make_transport(self) -> Transport:
        with _invalid_url("LOANS_HUB_URL"):
            return transport_from_url(self.hub_url, password=_secret(self.hub_password))

    def make_storage(self) -> Storage:
        if not self.database_url:
            raise SettingsError("LOANS_DATABASE_URL is not set; the loans service needs a database")
        with _invalid_url("LOANS_DATABASE_URL"):
            return storage_from_url(self.database_url, password=_secret(self.database_password))


class SettingsError(Exception):
    """A setting is missing or invalid."""


@contextmanager
def _invalid_url(setting: str) -> Iterator[None]:
    """Report the URL helpers' ``ValueError`` (unknown scheme, bad option) as a setting error."""
    try:
        yield
    except ValueError as exc:
        raise SettingsError(f"{setting}: {exc}") from None


def load_settings() -> LoansSettings:
    """Read the settings, turning a missing hub URL into a clear message."""
    from pydantic import ValidationError

    try:
        return LoansSettings()
    except ValidationError as exc:
        missing = [str(e["loc"][0]) for e in exc.errors() if e["type"] == "missing"]
        if missing:
            names = ", ".join(f"LOANS_{name.upper()}" for name in missing)
            raise SettingsError(f"missing setting: {names}") from None
        raise SettingsError(str(exc)) from None


def _secret(value: SecretStr | None) -> str | None:
    return value.get_secret_value() if value is not None else None
