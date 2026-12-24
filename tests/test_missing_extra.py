"""Using a backend whose extra isn't installed gives a clear recordhub error.

Each check runs in a child interpreter in which the backend drivers can't be imported, as in an
install without extras.
"""

from __future__ import annotations

import subprocess
import sys
import textwrap

import pytest

BLOCK = """
import importlib.abc
import sys

BLOCKED = {"sqlalchemy", "asyncpg", "aio_pika", "aiormq", "pamqp", "nats"}

class Block(importlib.abc.MetaPathFinder):
    def find_spec(self, name, path=None, target=None):
        if name.partition(".")[0] in BLOCKED:
            raise ModuleNotFoundError(f"No module named {name!r}", name=name)
        return None

sys.meta_path.insert(0, Block())
"""


def _run(code: str) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        [sys.executable, "-c", BLOCK + textwrap.dedent(code)],
        capture_output=True,
        text=True,
        timeout=60,
        check=False,
    )


CASES = [
    ("import recordhub.storage.postgres", "postgres"),
    ("import recordhub.transport.rabbitmq", "rabbitmq"),
    ("import recordhub.transport.nats", "nats"),
    ("recordhub.storage_from_url('postgresql://u:p@h/db')", "postgres"),
    ("recordhub.transport_from_url('amqp://h/')", "rabbitmq"),
    ("recordhub.transport_from_url('nats://h')", "nats"),
]


@pytest.mark.parametrize(("statement", "extra"), CASES, ids=[c[0] for c in CASES])
def test_missing_extra_raises_a_recordhub_error(statement: str, extra: str) -> None:
    result = _run(
        f"""
        import recordhub
        try:
            {statement}
        except recordhub.MissingExtraError as exc:
            assert isinstance(exc, ImportError), "not an ImportError"
            assert isinstance(exc, recordhub.RecordHubError), "not a RecordHubError"
            print(exc)
        else:
            raise SystemExit("no error raised")
        """
    )
    assert result.returncode == 0, result.stderr
    assert f"pip install 'recordhub[{extra}]'" in result.stdout


def test_core_works_without_any_backend() -> None:
    result = _run(
        """
        import recordhub
        from recordhub.storage import MemoryStorage
        from recordhub.transport import MemoryTransport

        recordhub.storage_from_url("memory://")
        recordhub.transport_from_url("memory://")
        MemoryStorage()
        MemoryTransport()
        print("ok")
        """
    )
    assert result.returncode == 0, result.stderr
    assert result.stdout.strip() == "ok"
