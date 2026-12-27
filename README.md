# recordhub

A library for services that own **versioned records** and publish every change to
**live feeds filtered by record keys**.

Every change is written to the database first, together with its change event.
Once it commits, the event is published to the message hub, where any client
listening on matching keys is notified. Both layers are pluggable: Postgres for
storage; RabbitMQ or NATS for the hub.

* Records are never edited in place. Each change stores a new version, so the full
  history is always available.
* Clients make changes over request/reply. Updates are checked against the
  version the caller read, so concurrent edits can't silently overwrite each other.
  An optional idempotency key makes any write safe to retry.
* Clients open a **feed** filtered by **key fields**. A feed returns a snapshot
  and then every change, in order, without gaps between the two.
* You define the fields, the table name, the key fields, validation, reactions to
  changes and custom operations. recordhub handles the rest.

Backends included:

| Layer | Backends |
|---|---|
| Storage | `MemoryStorage`, `PostgresStorage` (`recordhub[postgres]`) |
| Message hub | `MemoryTransport`, `RabbitMQTransport` (`recordhub[rabbitmq]`), `NatsTransport` (`recordhub[nats]`) |

`MemoryStorage` and `MemoryTransport` are for tests only. `MemoryStorage` keeps
records in process memory, so nothing is persisted. `MemoryTransport` works only
within a single process. Production services use `PostgresStorage` with
`RabbitMQTransport` or `NatsTransport`.

## Install

recordhub needs Python 3.11 or later. Install it with the extras for the backends you use:

| Extra | Adds |
|---|---|
| `postgres` | `PostgresStorage` (SQLAlchemy and asyncpg) |
| `rabbitmq` | `RabbitMQTransport` (aio-pika) |
| `nats` | `NatsTransport` (nats-py) |
| `all` | all three |

Without extras only pydantic is installed, and the in-memory backends work. Using a backend
whose extra is missing raises `MissingExtraError`, which names the extra to install.

From the Git tag (until the package is on the package index):

```bash
pip install "recordhub[postgres,rabbitmq] @ git+https://github.com/grp3d/recordhub@v0.1.0"
uv add "recordhub[postgres,rabbitmq] @ git+https://github.com/grp3d/recordhub@v0.1.0"
```

Once it is published to the package index:

```bash
pip install "recordhub[postgres,rabbitmq]"
uv add "recordhub[postgres,rabbitmq]"
```

## Concepts

| Term | Meaning |
|---|---|
| **Record type** | A kind of record. You declare it by subclassing `RecordType`. |
| **Record data** | The fields of a record type, declared by subclassing `RecordData` (a Pydantic model). |
| **Record** | One version of one record: `id`, `version`, `status`, `data`, plus who created and last changed it, when, and with which operation. |
| **Key fields** | The `str` fields that feeds can filter on. A feed selects records by exact key values, and any key field it omits matches anything. |
| **Status** | `active` or `deleted` for every type, plus any statuses the type declares. |
| **Operation** | A request a client can make. Built in: `create`, `get`, `history`, `query`, `update`, `delete`. Record types can add their own. |
| **Unit of work** | One transaction. Everything a request causes, including writes from hooks, commits or rolls back together. Change events go out only after the commit. |
| **Actor** | Who made a change, recorded on every version. |

## Defining a record type

```python
from uuid import UUID
from pydantic import BaseModel
from recordhub import HookContext, Record, RecordData, RecordType, RejectedError, operation


class TaskData(RecordData):
    team: str  # key field
    queue: str  # key field
    title: str
    estimate_hours: float
    labels: list[str] = []


class ReassignParams(BaseModel):
    id: UUID
    queue: str


class TaskType(RecordType[TaskData]):
    name = "task"  # identifies the type on the message hub
    table = "tasks"  # storage table name
    data_model = TaskData
    key_fields = ("team", "queue")  # what feeds can filter by
    key_fields_mutable = True  # updates may move a task to another queue
    statuses = frozenset({"active", "deleted", "done"})

    async def validate(self, data, ctx, current):
        if data.estimate_hours <= 0:
            raise RejectedError("estimate must be positive")
        return data

    @operation(params=ReassignParams, result=Record[TaskData])
    async def reassign(self, params: ReassignParams, ctx: HookContext) -> Record[TaskData]:
        task = await ctx.get(self, params.id)
        return await ctx.update(self, task.id, task.data.model_copy(update={"queue": params.queue}))
```

The class is checked when it is defined. Mistakes such as a key field that isn't a
`str`, an invalid table name, or a custom operation that shadows a built-in raise
`DefinitionError` at import time, not at runtime.

### What to set

| Attribute | Required | Purpose |
|---|---|---|
| `name` | yes | Lowercase identifier (max 48 characters) used in channel names. |
| `table` | yes | Lowercase identifier (max 48 characters). Backends may add derived tables (Postgres adds `<table>_history`). |
| `data_model` | yes | Your `RecordData` subclass. |
| `key_fields` | no, default `()` | Names of `str` fields (a `StrEnum` works) that feeds filter on. |
| `key_fields_mutable` | no, default `False` | Whether an update may change key values. If it does, subscribers of the old values also get the event, so the record leaves their view. |
| `statuses` | no, default `{active, deleted}` | All allowed statuses. Must include `active` and `deleted`. |
| `editable_statuses` | no, default `{active}` | Statuses in which clients may `update` a record. |
| `max_key_length` | no, default 64 | Keeps channel names within hub limits. |

Pass `abstract=True` in the class statement for a shared intermediate base class:
`class Audited(RecordType[D], abstract=True): ...`.

### What to override

Every hook is optional. All of them except `on_committed` run inside the unit of
work: raising any exception refuses the change and rolls back everything. Raise
`RejectedError` or `InvalidDataError` to send the caller a clear error.

| Hook | When it runs | Typical use |
|---|---|---|
| `validate(data, ctx, current) -> data` | Before a create (`current is None`) or an update with new data | Check rules and normalise values. Return the data to store. |
| `before_create(data, ctx)` | After `validate`, before insert | Checks that need other records. |
| `after_create(record, ctx)` | After insert | Write related records atomically through `ctx`. |
| `before_update(current, data, ctx)` | After `validate`, before the new version is stored | Rules about allowed transitions. |
| `after_update(previous, record, ctx)` | After the new version is stored | Keep related records in step. |
| `before_delete(current, ctx)` | Before the record is marked deleted | Refuse deletes. |
| `after_delete(previous, record, ctx)` | After the record is marked deleted | Clean up related records. |
| `on_committed(event)` | After the transaction commits, once per change event. The event reaches subscribers separately, through the outbox relay, and may not have been published yet. | Side effects outside the database. Errors are only logged. |

**Custom operations.** Decorate an `async def method(self, params, ctx)` with
`@operation(params=Model, result=Type)`. It runs as its own unit of work and is
served like a built-in operation. Its name is stored as `operation` on every
version it writes, which gives you an audit trail.

**`HookContext`** (`ctx`) offers `get`, `history`, `query`, `create`, `update`
(new data, a new status, or both) and `delete` for any registered record type.
`ctx.get(record_type, id, lock=True)` also locks the record until the unit of work
ends, so concurrent requests that lock it run one after another. Use it when a
decision depends on a record you read but don't write, for example checking a
limit before creating related records. (Updating a record already locks it.)
Writes through `ctx` run that type's hooks too. `ctx.actor` and `ctx.operation`
describe the request. Server-side code is trusted, so `ctx.update` may change
records whose status isn't in `editable_statuses`; clients can't.

Hooks are instance methods. Give your record type an `__init__` that takes its
dependencies, and pass configured instances to the service.

## Running a service

```python
from recordhub import RecordHubService, storage_from_url, transport_from_url

service = RecordHubService(
    storage=storage_from_url("postgresql://user:pw@db/app?schema=tasks"),
    transport=transport_from_url("amqp://user:pw@mq:5672/"),  # or nats://mq:4222
    record_types=[TaskType()],
    prefix="tasks",  # namespace on the hub; clients must use the same one
)
await service.serve_forever()
```

The URL helpers choose the storage and hub from the URL's scheme (see
[Configuration](#configuration)). You can also build the classes directly, for
example `PostgresStorage(url, schema="tasks")` from `recordhub.storage.postgres` or
`RabbitMQTransport(url)` from `recordhub.transport.rabbitmq`.

Run as many instances as you like against the same database and hub. Each request
is handled by one instance, and version checks in storage keep concurrent changes
safe. Services that share a database must serve a given record type under the
same prefix.

**Delivery guarantee.** Every committed change is published at least once, in
version order per record, through the service's message hub. Subscribers may see
an event twice; feeds discard versions they have already seen. Events for
different records may arrive in any order.

**Only deliverable changes are saved.** Every hub limits the size of a message,
and the limit applies to change events and replies as well as requests. A write
whose change event would exceed it fails with `MessageTooLargeError` before
anything is saved (the whole operation, for custom operations that change several
records), so every saved version can be delivered and read back. This matters for
custom operations and hooks that make a record's data larger than the request
did. A deletion's event carries the record's data too: if a deletion is refused,
shrink the data with an update first. A reply that would exceed the limit, such
as a query matching many large records, comes back as `MessageTooLargeError` at
once instead of timing out. The limit is the one the transport reports
(`Transport.max_message_size`): RabbitMQ's `max_message_size` option, NATS's
server `max_payload`, or the memory hub's `max_payload`; with no limit known,
nothing is refused early.

This works through a transactional outbox: each change event is stored in the
same database transaction as the change, and a relay in the service publishes it
from there and then deletes it. If the hub is down, events wait in the outbox and
go out in order once it is back. If a service stops before publishing, another
instance, or the next one to start, publishes what it left behind.

`RecordEngine` (`service.engine`) runs the same operations in-process without a
hub, for example from a batch job. Its changes go to the outbox too, and are
published once a service serving that record type is running.

## Configuration

recordhub reads no environment variables or settings files. Everything comes in
through arguments, so your application owns its configuration: environment
variables, a file per environment, secrets mounted by Docker or Kubernetes. A
client needs only the hub URL; storage and the settings below concern services.

### Storage and hub from URLs

`storage_from_url(url)` and `transport_from_url(url)` pick the class from the
URL's scheme. Building doesn't connect; the service (or `transport.connect()`)
does that later.

| Scheme | Builds |
|---|---|
| `postgresql://`, `postgres://`, `postgresql+asyncpg://` | `PostgresStorage` (driver asyncpg; other drivers are rejected) |
| `amqp://`, `amqps://` | `RabbitMQTransport` |
| `nats://`, `tls://` | `NatsTransport`; several servers as `nats://a:4222,b:4222` |
| `memory://` | `MemoryStorage` or `MemoryTransport`, for tests. `memory://name` shares one instance per name in the process, so a test can build a service and a client from the same URL |

Options for one kind of storage or hub can go in the URL's query string, so a
URL fully describes it, or be passed as keyword arguments, which win:

| Kind | Options |
|---|---|
| PostgreSQL | `schema`, `create_tables` |
| RabbitMQ | `exchange`, `prefetch`, `rpc_queue_expires` (seconds), `max_message_size` (bytes), `connection_name` |
| NATS | `queue_group`, `connection_name` |
| In-memory hub | `max_payload` (bytes) |

Other query parameters go to the driver unchanged where the driver reads them:
asyncpg (for example `?ssl=require`) and aio-pika (for example `?heartbeat=30`).
NATS and memory URLs read none, so anything else there is an error. So is an
option that belongs to another kind, such as `exchange` in a NATS URL: switching
hubs can't leave a setting silently ignored. Keyword arguments may also be
anything the class accepts that can't be written in a URL, such as nats-py's
`user_credentials=`.

`user=` and `password=` replace the URL's, so the address can live in ordinary
configuration and the password in a secret, with no percent-encoding.

### Service settings

| Argument | Default | What it controls |
|---|---|---|
| `outbox_poll_interval` | 0.5 s | How often the relay checks the outbox when nothing nudges it (for example, changes made by another process) |
| `outbox_claim_interval` | 2 s | How often an instance tries to take over publishing a record type; bounds the takeover time when the publishing instance stops |
| `outbox_batch_size` | 100 | The most events published per batch |
| `idempotency_retention` | 24 h | How long idempotency keys are kept |
| `idempotency_cleanup_interval` | 600 s | How often expired keys are deleted |
| `on_event_dropped` | none | Called with a `DroppedEvent` for each event the hub refused when it was published (see below) |

**Dropped events.** The size check above uses the limit the transport reports. If
the hub's real limit is lower (for example a RabbitMQ broker configured below the
transport's `max_message_size`), an event can still be refused when it is
published. It is then logged at ERROR and dropped, so later events keep flowing,
and feeds pick the change up at their next resync. `on_event_dropped` receives a
`DroppedEvent` (`record_type`, `record_id`, `version`, `size`, `error`) for each,
once, in publishing order, so you can count or alert on them. It may be a plain
function or a coroutine function. It runs in the publisher, so keep it quick or
hand the work off; an exception it raises is logged and ignored. The write limit
is read when the service starts: a NATS service that reconnects to a server with a
different `max_payload` needs a restart to pick it up (replies always use the
current limit).

Durations are a `timedelta` or a number of seconds. Invalid values raise
`ValueError` naming the setting. Once started, the service logs one INFO line on
the `recordhub.service` logger, with passwords left out and user names masked to
their last three characters:

```text
recordhub service started: storage=(postgres db:5432/app schema=tasks user=xxxapp) hub=(rabbitmq mq:5672/ exchange=recordhub.changes user=xxxapp) prefix=tasks record_types=task outbox_poll_interval=0.5s outbox_claim_interval=2s outbox_batch_size=100 idempotency_cleanup_interval=600s idempotency_retention=86400s
```

### A recommended pattern

With [pydantic-settings](https://docs.pydantic.dev/latest/concepts/pydantic_settings/)
(a dependency of your application, not of recordhub), one settings class covers
environment variables, `.env` files for local development and mounted secrets:

<!-- configuration-example:start -->
```python
from pathlib import Path

from pydantic import SecretStr
from pydantic_settings import BaseSettings, SettingsConfigDict

from recordhub import RecordHubService, storage_from_url, transport_from_url

SECRETS_DIR = Path("/run/secrets")  # Docker and Kubernetes secrets mounted as files


class Settings(BaseSettings):
    model_config = SettingsConfigDict(
        env_prefix="TASKS_",
        env_file=(".env", ".env.local"),  # local development; the environment wins
        # Only where it exists: pydantic-settings warns about a missing secrets directory.
        secrets_dir=SECRETS_DIR if SECRETS_DIR.is_dir() else None,
    )

    database_url: str = "memory://"
    database_password: SecretStr | None = None
    hub_url: str = "memory://tasks"
    hub_password: SecretStr | None = None
    outbox_poll_interval: float = 0.5  # seconds: simplest to set from the environment
    idempotency_retention: float = 24 * 3600


def secret(value: SecretStr | None) -> str | None:
    return value.get_secret_value() if value is not None else None


settings = Settings()
service = RecordHubService(
    storage=storage_from_url(settings.database_url, password=secret(settings.database_password)),
    transport=transport_from_url(settings.hub_url, password=secret(settings.hub_password)),
    record_types=[TaskType()],
    prefix="tasks",
    outbox_poll_interval=settings.outbox_poll_interval,
    idempotency_retention=settings.idempotency_retention,
)
```
<!-- configuration-example:end -->

Then each environment differs only in its settings, for example
`TASKS_DATABASE_URL=postgresql://tasks@db/app?schema=tasks`,
`TASKS_HUB_URL=nats://nats-1:4222,nats-2:4222`, and the passwords in files
`/run/secrets/tasks_database_password` and `/run/secrets/tasks_hub_password`.
Switching an environment from RabbitMQ to NATS means changing `TASKS_HUB_URL`.

## Using a client

```python
from recordhub import RecordClient, transport_from_url

transport = transport_from_url("amqp://user:pw@mq:5672/")  # the same hub URL as the service
await transport.connect()
tasks = RecordClient(transport, TaskType, actor="j.doe", prefix="tasks")

task = await tasks.create(
    TaskData(team="ops", queue="triage", title="rotate keys", estimate_hours=2)
)
task = await tasks.update(
    task, task.data.model_copy(update={"estimate_hours": 3})
)  # checks the version
await tasks.call("reassign", ReassignParams(id=task.id, queue="backlog"))
print(await tasks.history(task.id))

async with tasks.watch(team="ops") as feed:  # queue omitted, so it matches any queue
    print(feed.records)  # snapshot, keyed by id
    async for event in feed:  # ChangeEvent: change, record, previous_keys
        print(event.change, event.record.data)
```

Clients share the `RecordType` class with the service, so it belongs in a package
both sides import. The client uses only its declarations, never its hooks.

### Idempotent retries

If a write's reply is lost (a timeout, a dropped connection), you can't tell
whether it was applied. Pass an idempotency key, and send the same key again when
you retry:

```python
key = str(uuid4())  # or an id from your own domain; one per logical request
try:
    task = await tasks.create(data, idempotency_key=key)
except MessageTooLargeError:
    raise  # a TransportError too, but retrying can't help
except (TransportError, RequestInProgressError):  # timeout, hub down, still running
    task = await tasks.create(data, idempotency_key=key)  # never creates a second task
```

`create`, `update`, `delete` and `call` all accept a key (1 to 255 characters).

| Situation | Result |
|---|---|
| No key | As before. Nothing extra is stored. |
| First attempt with a key | Runs. The result is stored with the change, in the same transaction. |
| Same key and request, first attempt committed | The first attempt's result, unchanged, even if the record has changed since. Nothing runs again. |
| Same key, first attempt still running | `RequestInProgressError` at once; retry later |
| Same key, first attempt failed | Runs as a new attempt |
| Same key, different request | `IdempotencyKeyReusedError`; nothing runs |
| Same key after the retention period | Runs as a new attempt |

"Same request" means the same record type, operation, actor and parameters. Keys
are separate per record type, and kept for 24 hours by default
(`RecordHubService(idempotency_retention=...)`). The service deletes expired keys
itself.

Errors are raised as the same classes on the client and in the service. What each
one means for retrying:

| Error | Meaning | Retry? |
|---|---|---|
| `ConflictError` | Nothing was changed: the record changed since you read it, or the database aborted the change because of a concurrent one (deadlock, serialization failure, uniqueness violation) | Re-read, then retry |
| `StorageUnavailableError` | The service couldn't reach its database | Retry later. For a write, whether it was saved is unknown |
| `NoResponderError` | No service is serving the request | Yes, once a service is running |
| `RequestTimeoutError` | No reply in time. With RabbitMQ, also what a request sent to a service that is stopping gets: it is already queued for a consumer that is going away, so it waits for the full timeout rather than failing with `NoResponderError` | Outcome unknown; check before retrying a write, or retry with the same idempotency key |
| `RequestInProgressError` | A request with this idempotency key is still running | Retry later with the same key |
| `InvalidDataError`, `RejectedError` | The data or the change isn't allowed | Not unchanged |
| `IdempotencyKeyReusedError` | The key was already used for a different request | No: use a new key per request |
| `MessageTooLargeError` | The request, the reply or the change's event would exceed the hub's message size limit. For a refused write nothing was saved; for a custom operation whose *result* is too large, the change was saved but the reply refused | No. It subclasses `TransportError`, so catch it before `TransportError` when retrying |
| `NotFoundError` | No such record | No |

How feeds behave:

* A feed subscribes before it loads the snapshot, so nothing is lost in between.
* An event is applied only if its version is newer than what the feed holds. That
  makes duplicate or out-of-order deliveries harmless.
* A record that is deleted, or moves to other key values, leaves `feed.records`,
  and you still receive its event.
* After the transport reconnects, including while the feed is opening, the feed
  reloads the snapshot in the background and yields events for anything that
  changed meanwhile: the latest version of each changed record, once. These come
  in order after the events received before the reload, and are judged against
  `feed.records` when you reach them, so the result is exact however far behind
  your code is: `created` for a record the feed doesn't hold, `updated` for one it
  holds, `deleted` for a deleted record. If the service isn't reachable yet, the
  feed keeps retrying with backoff (first retry within half a second, then up to
  every 30 seconds), logging each failure at WARNING, until the reload succeeds or
  the feed is closed. Live events keep arriving meanwhile. `feed.resync()` does a
  single reload on demand, and raises if it fails.
* A feed whose matching records together are too large for one reply can't load
  them: `open()` raises `MessageTooLargeError`, and a reload after a reconnect logs
  the error and keeps retrying (live events still arrive) until the records fit
  again or the feed is closed. Narrow the filter or keep records small.
* A feed is single-use. Opening it twice, or again after `close()`, raises
  `RuntimeError`; create a new one with `watch()`.

## Application messages

Record changes are not the only thing an application may want to broadcast. A
monitor raising "payment due" alerts, say, has nothing to store; it only needs
to tell whoever is listening. Publish such messages on the same hub with
`Transport.publish`, under your prefix and a segment of your own (anything but
`rpc` and `changes`, which recordhub uses):

```python
await transport.publish(("loans", "alerts", "payment_due", lender_id, borrower_id), payload)
await transport.subscribe(("loans", "alerts", None, "L1", None), handler)  # None matches any
```

These messages are not stored and are not part of the delivery guarantee: a
subscriber that isn't running when one is sent never sees it. Anything that must
not be lost belongs in a record. `examples/loans/` does this in `monitor.py`.

## Example application

[`examples/loans/`](examples/loans/README.md) is a small loan book built on
recordhub: two record types with rule-checked operations, locking for concurrent
payments, a monitor publishing alerts, two subscribers, a command line and
pydantic-settings configuration. Its README walks through running it against the
servers in `docker-compose.yml`.

## Writing a backend

**Storage:** implement `Storage`, `StorageTransaction` and `OutboxLease` from
`recordhub.storage`. You need atomic version-checked appends, latest-version
lookup by id, history by id, and filtering by key values. For delivery and
retries you also need:

* an outbox written in the transaction (`add_outbox`), read in insertion order
  and deleted through a lease (`outbox_lease`), where at most one lease across
  all processes leads a given record type;
* idempotency entries (`get_idempotency`, `put_idempotency`,
  `purge_idempotency`), and a per-key lock that is never waited on
  (`transaction(idempotency_lock=...)`).

The `recordhub.storage.base` module docstring lists the guarantees the engine relies on. `MemoryStorage`
is the smallest complete example, and `tests/test_storage_contract.py` checks
them against any storage.

Both base classes have an optional `describe()`, used in the service's startup
line. Override it to say what the storage or hub is and where it points; never
include a password, and mask user names. The default is the class name.

**Message hub:** implement `Transport` from `recordhub.transport`. It needs
competing-consumer request/reply (`serve` and `request`), and fan-out
publish/subscribe with single-segment wildcards (`publish` and `subscribe`), with
ordered delivery to each subscriber. Channels are tuples of segments. Encode them
with `encode_segment`, which leaves only `[A-Za-z0-9_-%]`. Call
`_notify_reconnected()` after a reconnect. Override the `max_message_size` property
if the hub limits message sizes, so the service can refuse oversized changes and
replies early. Wrap `serve` and `subscribe` setup in
`recordhub.transport.base.complete_setup`, so a caller cancelled part-way leaves no
subscription behind.

To test a new backend, add it to the fixtures in `tests/conftest.py`; the whole
suite then runs against it.

## Public API

These names are public: you can rely on them, and before 1.0 every change that breaks them is
listed in the changelog. `tests/test_public_api.py` checks the lists.

| Module | Names |
|---|---|
| `recordhub` | Records and types: `RecordData`, `Record`, `RecordType`, `Status`, `ChangeEvent`, `ChangeType`, `HookContext`, `operation`. Service and client: `RecordHubService`, `RecordEngine`, `RecordClient`, `Feed`, `DroppedEvent`. Configuration: `storage_from_url`, `transport_from_url`. Errors: `RecordHubError` and its subclasses `DefinitionError`, `NotFoundError`, `ConflictError`, `InvalidDataError`, `IdempotencyKeyReusedError`, `RejectedError`, `UnknownOperationError`, `StorageUnavailableError`, `RequestInProgressError`, `TransportError`, `NoResponderError`, `RequestTimeoutError`, `MessageTooLargeError`, `MissingExtraError` |
| `recordhub.storage` | `Storage`, `StorageTransaction`, `OutboxLease`, `OutboxEntry`, `IdempotencyEntry` (for writing a storage), `MemoryStorage`, `storage_from_url` |
| `recordhub.transport` | `Transport`, `Subscription`, `encode_segment` (for writing a hub), `MemoryTransport`, `MemoryBroker`, `transport_from_url` |
| `recordhub.storage.postgres` | `PostgresStorage` (needs `recordhub[postgres]`) |
| `recordhub.transport.rabbitmq` | `RabbitMQTransport` (needs `recordhub[rabbitmq]`) |
| `recordhub.transport.nats` | `NatsTransport` (needs `recordhub[nats]`) |

Importing a backend module, or passing its URL to a URL helper, without its extra raises
`MissingExtraError`, which names the extra to install.

Everything else is internal and may change in any release without notice: the subpackages
`recordhub.core`, `recordhub.client`, `recordhub.service` and `recordhub.errors` (import their
names from `recordhub`), the `base`, `memory` and `url` modules inside `recordhub.storage` and
`recordhub.transport`, and every module whose name starts with an underscore. Internal modules
keep working if imported, without any promise.

## Wire format

All messages are JSON.

* Request channel: `(prefix, "rpc", record_type, operation)`, for example
  NATS subject `tasks.rpc.task.update` or RabbitMQ queue `tasks.rpc.task.update`.
* Request: `{"actor": "...", "params": {...}, "idempotency_key": "..."}`. The key
  is optional. The params for each built-in operation are in
  `recordhub.core.protocol`.
* Reply: `{"ok": true, "result": ...}` or
  `{"ok": false, "error": {"code": "conflict", "message": "..."}}`. Each code maps
  to an exception class in `recordhub.errors`, which the client raises.
* Change topic: `(prefix, "changes", record_type, key_value_1, ..., key_value_n)`.
  The payload is a `ChangeEvent`: `change`, the full `record`, and
  `previous_keys` when the key values moved.

## Postgres layout

For each record type, `PostgresStorage` creates:

* `<table>`: the latest version of each record. Columns: `id`, `version`,
  `status`, `key_<field>` for each key field (indexed together), `data` (JSONB),
  `created_at`, `created_by`, `updated_at`, `updated_by`, `operation`.
* `<table>_history`: every version, with primary key `(id, version)`.

And, shared by all record types:

* `recordhub_outbox`: change events committed but not yet published, deleted once
  published.
* `recordhub_idempotency`: stored results of writes that carried an idempotency
  key, with primary key `(record_type, key)`.

Tables are created when the service starts. To manage migrations with Alembic
instead, pass `create_tables=False` and point Alembic at `storage.metadata`.

## Design notes

* **The broker does the fan-out; the service keeps no subscriber list.** Each change
  is published to a topic built from the record's key values, and each feed binds
  with a wildcard pattern. So there's no subscription registry in the service, no
  heartbeats and no "everyone resubscribe" broadcast after a restart. Any number of
  service instances can run side by side, because none of them holds state the
  others need.
* **Subscribe first, then snapshot.** A feed subscribes before it queries, and
  applies an event only if its version is newer than what it holds. That closes
  the gap between the snapshot and the live stream, and makes duplicate or
  repeated deliveries harmless (for example when an event is published again
  after a failure, or when a record that moved keys reaches the same feed twice).
* **One publisher per record type, through the outbox.** Events are stored with
  the change and published by a relay. For each record type, one service
  instance at a time publishes, chosen by a PostgreSQL advisory lock, so a
  record's versions go out in order even with many instances. If that instance
  stops or loses its connection, the lock is released and another takes over
  within seconds. A request with an idempotency key holds a second, per-key
  advisory lock for its transaction, which is how a concurrent retry is detected
  without waiting.
* **Events carry the full record.** A subscriber never has to fetch after an event,
  and a missed intermediate event never corrupts state: the next event or resync
  brings it current.
* **Versions are numbers, and the check is atomic.** `update` and `delete` compare
  against the version the caller read, inside the same storage statement that
  writes the new version (`UPDATE ... WHERE version = :expected`, plus a row lock
  on Postgres). Concurrent changes can't overwrite each other.
* **Key values are fixed unless the type allows changes.** By default, an update
  can't move a record to other key values. With `key_fields_mutable = True` it can,
  and the event also goes to the old key values, so those subscribers see the
  record leave.
* **Hub-neutral channel names.** The core describes channels as tuples of segments,
  and each transport translates them into its own syntax and escaping. Nothing
  above the transport layer depends on NATS or AMQP naming rules.
* **Internal errors are not leaked.** Expected failures go back to the caller with
  a stable code (`not_found`, `conflict`, `invalid`, `rejected`...). Anything
  unexpected is logged on the service, and the caller gets only `internal error`.

## Status

Version 0.2.0. Verified against live servers (Postgres 16, RabbitMQ 3.13, NATS 2.10)
on 2026-12-26 with Python 3.11 and 3.13; CI runs the same suite on 3.11 to 3.14 and with the
oldest dependency versions `pyproject.toml` allows:

| Component | Tested |
|---|---|
| Core, engine, service, client, feeds | Full suite against every backend combination, including feed misuse, idempotent retries, outbox delivery, feed recovery with a lagging consumer and reconnects while a feed opens, size limits (oversized changes refused before saving, oversized replies failing at once, dropped-event reports), and lifecycle checks (cancelled opens and starts, stopping with handlers running, closing with requests waiting, a reconnect mid-request, 20 start/stop cycles) with no task, subscription or warning left behind. Feed recovery with the service down, a randomized recovery check (500 seeded sequences), startup cleanup and outbox failure handling (hub down, repeated publish, too-large events) in memory |
| Outbox and idempotency storage | Contract tests on `MemoryStorage` and `PostgresStorage`. Two service instances on one database: per-record order, leader takeover, concurrent retries across instances |
| `PostgresStorage` | End-to-end suite with the in-memory hub, RabbitMQ and NATS. Error mapping with real driver errors: every mapped SQLSTATE, a real deadlock, a connection killed mid-transaction, and an unreachable database |
| `RabbitMQTransport` | End-to-end suite, including `NoResponderError`; broker restarts with an open feed and with a request in flight, including the client reconnecting before the service; startup failure or cancellation closes the connection |
| `NatsTransport` | Same as RabbitMQ |
| Loans example (`examples/loans/`) | Its rules, command line, monitor and subscribers against every backend combination, including concurrent payments, closes and rollovers on one loan; the walkthrough run by hand on Postgres with RabbitMQ and with NATS |
| Configuration | The whole suite builds its storage and hubs with `storage_from_url` / `transport_from_url`. Separate user and password, right and wrong, on Postgres, RabbitMQ and NATS with a login; driver options in the URL; tuning settings' effect and validation; startup line with real servers; the README example, run from environment variables |

The end-to-end tests in `tests/test_service.py` run against every backend
combination whose server URL is set. The restart tests in
`tests/test_reconnect.py` also need the broker's container name (see
Development). They restart the container, change a record while the hub is
down, and check that the feed picks up both that change and later live ones,
including when the client reconnects before the service and its first resyncs
fail.

## Known limitations

* **Changes and replies are limited by the hub's message size.** Oversized
  changes are refused before they are saved and oversized replies fail at once
  (see "Only deliverable changes are saved"). A query whose matching records
  together exceed the limit fails, even when each record fits; there is no paging
  yet. An event refused when published despite the check (the hub's real limit
  is lower than the transport reports) is logged, reported to `on_event_dropped`
  and skipped; feeds pick the change up when they next resync.
* **With RabbitMQ, a request to a service that is stopping times out** (the full
  client timeout, `RequestTimeoutError`) instead of failing with
  `NoResponderError`: the request is already queued for the consumer that is going
  away.
* **Publishing is spread by record type, not within one.** One instance publishes
  all events of a record type, which keeps them in order but limits throughput
  per type to one relay.
* **A NATS server that can't be reached at startup is retried for about two
  minutes** (nats-py's reconnect settings: 60 attempts, 2 s apart) before `start()`
  fails. Pass `max_reconnect_attempts=` and `reconnect_time_wait=` to
  `transport_from_url` or `NatsTransport` to change it. A refused login fails at
  once.
* **The actor is taken on trust.** Control who can reach the hub with the hub's
  own authentication: RabbitMQ users and vhosts, NATS accounts.
* Feeds remember the last version they saw for every record that passed through
  them, for the life of the feed.
* NATS limits messages to 1 MB by default (`max_payload`). RabbitMQ limits them
  to 128 MiB (`max_message_size`, matched by the transport option of the same
  name). RabbitMQ routing keys are limited to 255 bytes, which `max_key_length`
  helps keep within.

## Releasing

1. Make sure CI is green on the commit you will release.
2. Set the version in `pyproject.toml` (for example `0.2.0`).
3. In `CHANGELOG.md`, rename `## Unreleased` to `## [0.2.0] - <today's date>` and add an
   empty `## Unreleased` above it. Update the version in the README's Status.
4. Check: `uv run pytest tests/test_release.py`, then `rm -rf dist && uv build`,
   `uvx twine check --strict dist/*` and `uv run python scripts/check_dist.py dist`.
5. Commit, then tag and push:

   ```bash
   git tag -a v0.2.0 -m "recordhub 0.2.0"
   git push origin main v0.2.0
   ```

6. The tag runs `.github/workflows/release.yml`: it builds and checks the package, checks the
   tag matches the version, and creates a GitHub release with the wheel and source archive
   attached and the changelog entry as its notes. Nothing is uploaded to the package index.

### Publishing to the package index (later)

1. Check the name `recordhub` is still free on pypi.org.
2. Set up trusted publishing for the repository on pypi.org (or create an API token), and add
   an upload step to the release workflow (`pypa/gh-action-pypi-publish`), or upload by hand
   with `uv publish`.
3. Try it on test.pypi.org first. A version uploaded to the package index can never be
   replaced or uploaded again, even after deleting it: a mistake means a new version number.

## Development

```bash
uv sync --all-extras
uv run pytest                     # in-memory backends only (includes examples/)

docker compose up -d --wait       # Postgres, RabbitMQ, NATS (and NATS with a login)
export RECORDHUB_TEST_POSTGRES_URL=postgresql+asyncpg://recordhub:recordhub@localhost:55432/recordhub
export RECORDHUB_TEST_RABBITMQ_URL=amqp://guest:guest@localhost:5672/
export RECORDHUB_TEST_NATS_URL=nats://localhost:4222
export RECORDHUB_TEST_NATS_AUTH_URL=nats://localhost:4223      # NATS requiring a login
export RECORDHUB_TEST_RABBITMQ_CONTAINER=recordhub-rabbitmq-1   # enables the restart tests
export RECORDHUB_TEST_NATS_CONTAINER=recordhub-nats-1
export RECORDHUB_TEST_NO_SKIPS=1  # a skipped test fails the run
uv run pytest                     # also runs against the real servers

uv run ruff check . && uv run ruff format --check .
uv run mypy --strict src examples tests scripts

uv build                          # the package checks
uvx twine check --strict dist/*
uv run python scripts/check_dist.py dist     # only the library, licence and metadata
bash scripts/smoke_install.sh dist           # fresh installs with no extras and each extra
```

Tests whose server isn't configured are skipped; with `RECORDHUB_TEST_NO_SKIPS=1` any skip
fails the run, which is how a full live run shows it ran everything.

GitHub Actions (`.github/workflows/ci.yml`) runs all of this on every push and pull request:
lint and strict types, the package checks, and the full live suite on Python 3.11, 3.12, 3.13
and 3.14 with nothing skipped. One more job runs the suite on Python 3.11 with every direct
dependency at the oldest version `pyproject.toml` allows (`uv sync --all-extras --resolution
lowest-direct`), so the declared lower bounds are tested too. That resolution rewrites
`uv.lock`, so run it locally only in a scratch copy.

Compose publishes Postgres on host port 55432, not 5432, so it doesn't clash
with a local Postgres. Set `RECORDHUB_POSTGRES_PORT` to use a different port,
and change the test URL to match.
