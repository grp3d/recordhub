"""The public API: the names each public module offers, and nothing else.

Changing what a public module exports makes this fail until the lists below (and the README's
"Public API" section) are updated on purpose.
"""

from __future__ import annotations

import ast
import importlib
import inspect
import types
from pathlib import Path

import pytest

from recordhub import RecordHubError

PUBLIC: dict[str, set[str]] = {
    "recordhub": {
        # records and types
        "ChangeEvent",
        "ChangeType",
        "HookContext",
        "Record",
        "RecordData",
        "RecordType",
        "Status",
        "operation",
        # service and client
        "DroppedEvent",
        "Feed",
        "RecordClient",
        "RecordEngine",
        "RecordHubService",
        # configuration
        "storage_from_url",
        "transport_from_url",
        # errors
        "ConflictError",
        "DefinitionError",
        "IdempotencyKeyReusedError",
        "InvalidDataError",
        "MessageTooLargeError",
        "MissingExtraError",
        "NoResponderError",
        "NotFoundError",
        "RecordHubError",
        "RejectedError",
        "RequestInProgressError",
        "RequestTimeoutError",
        "StorageUnavailableError",
        "TransportError",
        "UnknownOperationError",
    },
    "recordhub.storage": {
        "IdempotencyEntry",
        "MemoryStorage",
        "OutboxEntry",
        "OutboxLease",
        "Storage",
        "StorageTransaction",
        "storage_from_url",
    },
    "recordhub.transport": {
        "MemoryBroker",
        "MemoryTransport",
        "Subscription",
        "Transport",
        "encode_segment",
        "transport_from_url",
    },
    "recordhub.storage.postgres": {"PostgresStorage"},
    "recordhub.transport.rabbitmq": {"RabbitMQTransport"},
    "recordhub.transport.nats": {"NatsTransport"},
}

PACKAGES = {"recordhub", "recordhub.storage", "recordhub.transport"}


def _defined_names(module: types.ModuleType) -> set[str]:
    """Top-level names a module defines itself (classes, functions, assignments)."""
    assert module.__file__ is not None
    tree = ast.parse(Path(module.__file__).read_text())
    names: set[str] = set()
    for node in tree.body:
        if isinstance(node, ast.ClassDef | ast.FunctionDef | ast.AsyncFunctionDef):
            names.add(node.name)
        elif isinstance(node, ast.Assign):
            names.update(t.id for t in node.targets if isinstance(t, ast.Name))
        elif isinstance(node, ast.AnnAssign) and isinstance(node.target, ast.Name):
            names.add(node.target.id)
    return names


@pytest.mark.parametrize("name", sorted(PUBLIC))
def test_all_matches_the_public_list(name: str) -> None:
    module = importlib.import_module(name)
    exported = set(module.__all__)
    added, removed = exported - PUBLIC[name], PUBLIC[name] - exported
    assert not added and not removed, f"{name}: added {sorted(added)}, removed {sorted(removed)}"


@pytest.mark.parametrize("name", sorted(PUBLIC))
def test_public_names_import_and_have_the_right_kind(name: str) -> None:
    module = importlib.import_module(name)
    for attr in PUBLIC[name]:
        value = getattr(module, attr)
        assert inspect.isclass(value) or callable(value), f"{name}.{attr}"
        if attr.endswith("Error"):
            assert inspect.isclass(value) and issubclass(value, RecordHubError), attr


@pytest.mark.parametrize("name", sorted(PUBLIC))
def test_no_unlisted_public_names(name: str) -> None:
    module = importlib.import_module(name)
    if name in PACKAGES:
        # A package's namespace is its API: everything public in it must be listed.
        candidates = {n for n, v in vars(module).items() if not isinstance(v, types.ModuleType)}
    else:
        # A backend module: only what it defines counts; its imports are its own business.
        candidates = _defined_names(module)
    unlisted = {n for n in candidates if not n.startswith("_")} - set(module.__all__)
    assert not unlisted, f"{name} has public names not in __all__: {sorted(unlisted)}"
