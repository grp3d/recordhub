#!/usr/bin/env bash
# Install the built wheel into fresh virtual environments, with no extras and with each extra on
# its own, and check that each install works and pulls in only what it should.
#
# Usage: scripts/smoke_install.sh DIST_DIR        (needs uv)
set -euo pipefail

dist="${1:?usage: scripts/smoke_install.sh DIST_DIR}"
wheel="$(ls "$dist"/recordhub-*-py3-none-any.whl)"
python="${SMOKE_PYTHON:-3.13}"
work="$(mktemp -d)"
trap 'rm -rf "$work"' EXIT

check() {
  local extra="$1" venv="$work/venv-${1:-none}" spec="$wheel"
  [ -n "$extra" ] && spec="$wheel[$extra]"
  uv venv -q --python "$python" "$venv"
  uv pip install -q --python "$venv/bin/python" "$spec"
  (cd "$work" && "$venv/bin/python" -I - "$extra" <<'PY')
import asyncio
import importlib.metadata as md
import sys

import recordhub
from recordhub import MissingExtraError, RecordClient, RecordData, RecordHubService, RecordType

extra = sys.argv[1]
DRIVERS = {"sqlalchemy", "asyncpg", "greenlet", "aio-pika", "aiormq", "pamqp", "nats-py"}
EXPECTED = {
    "": set(),
    "postgres": {"sqlalchemy", "asyncpg"},
    "rabbitmq": {"aio-pika", "aiormq", "pamqp"},
    "nats": {"nats-py"},
}
installed = {d.metadata["Name"].lower() for d in md.distributions()}
unexpected = (installed & DRIVERS) - EXPECTED[extra] - ({"greenlet"} if extra == "postgres" else set())
assert not unexpected, f"[{extra or 'no extras'}] unexpected packages: {sorted(unexpected)}"
missing = EXPECTED[extra] - installed
assert not missing, f"[{extra}] missing packages: {sorted(missing)}"
core = [r for r in md.requires("recordhub") or [] if "extra ==" not in r]
assert [r.split(">")[0].strip() for r in core] == ["pydantic"], core

URLS = {
    "postgres": ("storage_from_url", "postgresql://u:p@localhost/db", "PostgresStorage"),
    "rabbitmq": ("transport_from_url", "amqp://localhost/", "RabbitMQTransport"),
    "nats": ("transport_from_url", "nats://localhost", "NatsTransport"),
}
for name, (helper, url, cls) in URLS.items():
    build = getattr(recordhub, helper)
    if name == extra:
        built = build(url)
        assert type(built).__name__ == cls, built
    else:
        try:
            build(url)
        except MissingExtraError as exc:
            assert f"recordhub[{name}]" in str(exc), exc
        else:
            raise AssertionError(f"{url} built without the {name} extra")


class NoteData(RecordData):
    owner: str
    text: str


class NoteType(RecordType[NoteData]):
    name = "note"
    table = "notes"
    data_model = NoteData
    key_fields = ("owner",)


async def round_trip() -> None:
    storage = recordhub.storage_from_url("memory://")
    service = RecordHubService(
        storage=storage, transport=recordhub.transport_from_url("memory://smoke"),
        record_types=[NoteType()],
    )
    await service.start()
    try:
        transport = recordhub.transport_from_url("memory://smoke")
        await transport.connect()
        client = RecordClient(transport, NoteType, actor="smoke")
        note = await client.create(NoteData(owner="a", text="hello"))
        assert (await client.get(note.id)).data.text == "hello"
        await transport.close()
    finally:
        await service.stop()


asyncio.run(round_trip())
print(f"ok: recordhub {md.version('recordhub')} [{extra or 'no extras'}]")
PY
}

for extra in "" postgres rabbitmq nats; do
  check "$extra"
done
