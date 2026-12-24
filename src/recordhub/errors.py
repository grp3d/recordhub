"""Exceptions shared by the service and its clients.

Every error that can cross the wire has a stable ``code``. The service sends
the code and message back to the caller, and the client re-raises the matching
exception class, so callers can catch the same types on both sides.
"""

from __future__ import annotations


class RecordHubError(Exception):
    """Base class for every recordhub error."""

    code = "internal"


class DefinitionError(RecordHubError):
    """A record type is declared incorrectly. Raised when the class is defined."""

    code = "definition"


class NotFoundError(RecordHubError):
    """The requested record does not exist."""

    code = "not_found"


class ConflictError(RecordHubError):
    """Nothing was changed. Re-read and retry.

    The record changed since the caller read it, or the database aborted the
    change because of a concurrent one (deadlock, serialization failure or a
    uniqueness violation).
    """

    code = "conflict"


class InvalidDataError(RecordHubError):
    """The request or record data is malformed or breaks a rule."""

    code = "invalid"


class RejectedError(RecordHubError):
    """The change is well formed but not allowed in the record's current state.

    Record type hooks raise this to refuse a change; the whole unit of work is
    rolled back.
    """

    code = "rejected"


class UnknownOperationError(RecordHubError):
    """The record type has no operation with that name."""

    code = "unknown_operation"


class StorageUnavailableError(RecordHubError):
    """The database could not be reached or the connection was lost. Retry later.

    If it is raised for a write, whether that write was committed is unknown.
    """

    code = "storage_unavailable"


class RequestInProgressError(RecordHubError):
    """A request with this idempotency key is still being processed.

    Retry later with the same key.
    """

    code = "in_progress"


class IdempotencyKeyReusedError(InvalidDataError):
    """The idempotency key was already used for a different request. Not retryable."""

    code = "idempotency_key_reused"


class TransportError(RecordHubError):
    """The message hub failed to deliver a message."""

    code = "transport"


class NoResponderError(TransportError):
    """No service instance is listening for the request."""

    code = "no_responder"


class RequestTimeoutError(TransportError):
    """No reply arrived before the timeout."""

    code = "timeout"


class MessageTooLargeError(TransportError):
    """The message hub refuses a message this large. Not retryable."""

    code = "message_too_large"


_BY_CODE: dict[str, type[RecordHubError]] = {
    cls.code: cls
    for cls in (
        RecordHubError,
        DefinitionError,
        NotFoundError,
        ConflictError,
        InvalidDataError,
        RejectedError,
        UnknownOperationError,
        StorageUnavailableError,
        RequestInProgressError,
        IdempotencyKeyReusedError,
        TransportError,
        NoResponderError,
        RequestTimeoutError,
        MessageTooLargeError,
    )
}


def error_from_code(code: str, message: str) -> RecordHubError:
    """Rebuild the exception a service reported, falling back to the base class."""
    return _BY_CODE.get(code, RecordHubError)(message)


class MissingExtraError(RecordHubError, ImportError):
    """An optional backend is used but its extra isn't installed.

    The message names the extra, for example ``pip install 'recordhub[postgres]'``. It is also
    an ``ImportError``, since that is what it replaces.
    """
