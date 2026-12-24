"""Channel names, in hub-neutral form.

A channel is a tuple of segments. Transports turn it into their own syntax
(NATS subjects, RabbitMQ routing keys...) and escape the segments, so key values
may contain any characters.

* requests:  (prefix, "rpc", record_type, operation)
* changes:   (prefix, "changes", record_type, key_value_1, ..., key_value_n)
"""

from __future__ import annotations

from recordhub.core.record_type import KeyPattern

Topic = tuple[str, ...]
Pattern = tuple[str | None, ...]
"""Like ``Topic``, but ``None`` segments match any single segment."""


def request_channel(prefix: str, record_type: str, operation: str) -> Topic:
    return (prefix, "rpc", record_type, operation)


def change_topic(prefix: str, record_type: str, key_values: tuple[str, ...]) -> Topic:
    return (prefix, "changes", record_type, *key_values)


def change_pattern(prefix: str, record_type: str, pattern: KeyPattern) -> Pattern:
    return (prefix, "changes", record_type, *pattern)
