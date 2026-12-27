# Changelog

All notable changes to this project are recorded here, in the format of
[Keep a Changelog](https://keepachangelog.com/en/1.1.0/). The project follows
[semantic versioning](https://semver.org/); before 1.0, minor versions may break
compatibility, and every break is listed.

## Unreleased

## [0.2.0] - 2026-12-26

0.1.1 was published briefly and withdrawn (its fix for feeds that lag behind was
incomplete); its fixes, completed, are included here.

### Changed

- **Changes too large for the hub are refused before they are saved.** Every hub
  limits the size of a message, and that limit applies to replies as well as
  events. A write whose change event would exceed it was saved, then its event was
  dropped: connected feeds kept showing the old version, and the record could no
  longer be read over the hub (on NATS the reader timed out; on RabbitMQ the
  oversized reply made the broker close the service's channel). Such writes now
  fail with `MessageTooLargeError` and nothing is saved, including the other
  changes of a custom operation and its idempotency outcome. This only affects
  writes that could not have been delivered or read back.
- **Replies too large for the hub fail at once.** The service sends a
  `message_too_large` error instead of an oversized reply, so the caller gets
  `MessageTooLargeError` immediately and the service's connection is unaffected.

### Added

- `Transport.max_message_size`: the hub's limit as each transport knows it (RabbitMQ's
  `max_message_size` option, NATS's server `max_payload`, the memory hub's
  `max_payload`), `None` when unknown. Custom transports keep working unchanged.
- `RecordEngine.max_event_size`, set by the service when it starts.
- `RecordHubService(on_event_dropped=...)` and `DroppedEvent`: a callback for each
  event the hub still refuses when it is published (its real limit lower than the
  transport reports). Each destination is tried; the callback is called once per
  event; an exception it raises is logged.
- `recordhub.transport.base.complete_setup`, for transports: finishes and undoes a
  `serve`/`subscribe` setup whose caller was cancelled.

### Fixed

- **Feeds recover exactly when the application lags behind.** After a reconnect,
  a feed compared the reloaded records with the events it had already yielded,
  ignoring events still waiting to be read. A record created and then deleted, or
  moved to other key values, while the hub was disconnected could stay in
  `feed.records` for good, and a record updated meanwhile could arrive as a second
  `created` event. The reload is now compared with the feed's records when
  iteration reaches it, so the result is exact and change kinds are right.
- **A reconnect while a feed is opening is no longer missed.** The feed now listens
  for reconnects before it subscribes, and recovers once open if the hub reconnected
  meanwhile.
- **`on_committed` documentation.** It runs after the transaction commits; the event
  reaches subscribers separately, through the outbox relay, and may not have been
  published yet. The README and the docstring said "after commit and publish".
  Behaviour is unchanged.
- **Cancelling a feed's `open()` or a service's `start()` part-way leaves nothing
  behind.** On RabbitMQ and NATS a cancelled subscription setup could leave a live
  subscription the caller never received (on RabbitMQ also a broken channel, with
  a raw `aiormq` error); a cancelled RabbitMQ connect left an orphaned connection.
- **Closing a client ends its waiting requests at once** with `TransportError`, on
  NATS (they waited out their timeout) and on the memory hub (they waited for the
  handler). Other NATS request errors now surface as `TransportError`.
- **Memory hub:** cancelled subscriptions no longer accumulate until the transport
  closes. A request whose caller times out or is cancelled no longer cancels the
  service's handler: it runs to completion, as on a real hub, so a write whose
  caller gave up may still be saved (behaviour change, for tests that relied on
  the old cancellation).
- **Documentation:** with RabbitMQ, a request sent to a service that is stopping
  waits for the full timeout (`RequestTimeoutError`) rather than failing with
  `NoResponderError`; the README says so.

A record that left a feed's filter and can no longer be fetched at all is now
removed from `feed.records` without an event (0.1.0 kept it). Records are never
removed from storage, so this should not occur in practice.

## [0.1.0] - 2026-12-24

First release: versioned records owned by a service, stored in PostgreSQL and
published through a transactional outbox to live feeds filtered by key fields,
over RabbitMQ or NATS. Requires Python 3.11 or later (tested on 3.11 to 3.14);
the only required dependency is pydantic, and each backend is an extra.

- **Records.** Record types with typed data, key fields, custom operations and
  hooks. Every change is a new version; deletes are soft.
  `HookContext.get(..., lock=True)` locks a record until the unit of work ends,
  so requests whose decisions depend on a record they only read run one after
  another.
- **Service and engine.** `RecordHubService` owns its record types and serves
  requests over the hub; `RecordEngine` applies changes directly. A failed or
  cancelled `start()` releases everything it opened. One INFO line at startup
  names the storage, hub and settings, with passwords left out and user names
  masked.
- **Transactional outbox.** Change events are stored in the same database
  transaction as the change, and a relay in each service publishes them: at least
  once, in version order per record. For each record type one service instance
  publishes at a time, chosen by a database lock; another takes over if it stops.
  Changes made through `RecordEngine` without a service are published once a
  service runs.
- **Idempotency keys.** `create`, `update`, `delete` and `call` (client and engine)
  accept `idempotency_key=`. A retry with the same key returns the first attempt's
  result; a retry while the first attempt runs raises `RequestInProgressError`; a
  key reused for a different request raises `IdempotencyKeyReusedError`. Keys are
  kept for `RecordHubService(idempotency_retention=...)`, 24 hours by default.
- **Clients and feeds.** `RecordClient` reads and writes records and follows them
  with `watch()`, by key values given as keyword arguments or as a mapping. Feeds
  resynchronise after a reconnect and retry a failed resync in the background
  with backoff. Opening a feed twice, or again after closing it, raises
  `RuntimeError`.
- **Backends.** `MemoryStorage`, `PostgresStorage`, `MemoryTransport`,
  `RabbitMQTransport` and `NatsTransport`. `PostgresStorage` creates its tables
  itself, or leaves them to your migrations with `create_tables=False`
  (`storage.metadata`). Writing another backend is described in the
  `recordhub.storage.base` and `recordhub.transport.base` docstrings.
- **Configuration.** `storage_from_url()` and `transport_from_url()` choose the
  backend from the URL's scheme, without connecting. recordhub's options can be
  URL query parameters or keyword arguments (arguments win); other query
  parameters go to the driver; `user=` and `password=` replace the URL's;
  `memory://name` shares one in-memory instance per name. Service settings
  `outbox_poll_interval`, `outbox_claim_interval`, `outbox_batch_size`,
  `idempotency_cleanup_interval` and `idempotency_retention` are validated when
  the service is created. The library reads no environment variables.
- **Errors.** Backend errors never reach the caller raw. PostgreSQL errors become
  `ConflictError`, `InvalidDataError`, `StorageUnavailableError` (including a
  failed login) or a generic "database error"; a hub that can't be reached or
  refuses the login raises `TransportError`. Transports refuse messages over the
  hub's size limit with `MessageTooLargeError`
  (`RabbitMQTransport(max_message_size=...)`, 128 MiB by default), and the relay
  logs and skips an event too large to publish. Using a backend whose extra isn't
  installed raises `MissingExtraError`, naming the extra to install.
- **Public API.** The names exported by `recordhub`, `recordhub.storage`,
  `recordhub.transport` and the three backend modules are public, listed in the
  README and checked by a test. Everything else is internal.
- **Packaging.** MIT licence; extras `postgres`, `rabbitmq`, `nats` and `all`;
  type information (`py.typed`); the built package holds only the library, its
  licence and its metadata.
- **Loans example** in `examples/loans/`: record types with rule-checked
  operations, a monitor publishing application messages, accounting and
  notification subscribers, a command line, and pydantic-settings configuration.
- **Automated checks.** Lint, strict types, package checks, and the full suite
  against PostgreSQL, RabbitMQ and NATS on Python 3.11 to 3.14 and with the oldest
  allowed dependency versions. Pushing a `v*` tag builds the package and attaches
  it to a GitHub release.
