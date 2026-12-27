"""recordhub: versioned records owned by a service, with live change feeds filtered by record keys.

Define a record type::

    from recordhub import RecordData, RecordType

    class TaskData(RecordData):
        team: str
        title: str

    class TaskType(RecordType[TaskData]):
        name = "task"
        table = "tasks"
        data_model = TaskData
        key_fields = ("team",)

Serve it::

    service = RecordHubService(storage=..., transport=..., record_types=[TaskType])
    await service.serve_forever()

Use it::

    client = RecordClient(transport, TaskType, actor="someone")
    task = await client.create(TaskData(team="ops", title="rotate keys"))
    async with client.watch(team="ops") as feed:
        async for event in feed: ...
"""

from recordhub.client import Feed, RecordClient
from recordhub.core import (
    ChangeEvent,
    ChangeType,
    HookContext,
    Record,
    RecordData,
    RecordType,
    Status,
    operation,
)
from recordhub.errors import (
    ConflictError,
    DefinitionError,
    IdempotencyKeyReusedError,
    InvalidDataError,
    MessageTooLargeError,
    MissingExtraError,
    NoResponderError,
    NotFoundError,
    RecordHubError,
    RejectedError,
    RequestInProgressError,
    RequestTimeoutError,
    StorageUnavailableError,
    TransportError,
    UnknownOperationError,
)
from recordhub.service import DroppedEvent, RecordEngine, RecordHubService
from recordhub.storage.url import storage_from_url
from recordhub.transport.url import transport_from_url

__all__ = [
    "ChangeEvent",
    "ChangeType",
    "ConflictError",
    "DefinitionError",
    "DroppedEvent",
    "Feed",
    "HookContext",
    "IdempotencyKeyReusedError",
    "InvalidDataError",
    "MessageTooLargeError",
    "MissingExtraError",
    "NoResponderError",
    "NotFoundError",
    "Record",
    "RecordClient",
    "RecordData",
    "RecordEngine",
    "RecordHubError",
    "RecordHubService",
    "RecordType",
    "RejectedError",
    "RequestInProgressError",
    "RequestTimeoutError",
    "Status",
    "StorageUnavailableError",
    "TransportError",
    "UnknownOperationError",
    "operation",
    "storage_from_url",
    "transport_from_url",
]
