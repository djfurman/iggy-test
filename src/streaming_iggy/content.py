"""Faker-backed content generators for Iggy producer messages."""

from __future__ import annotations

import json
import uuid
from collections.abc import Callable
from datetime import UTC, datetime

from faker import Faker

_DEFAULT_FAKER = Faker()


def _text(faker: Faker) -> bytes:
    sentences = faker.random_int(min=1, max=8)
    return faker.paragraph(nb_sentences=sentences).encode()


def _user(faker: Faker) -> bytes:
    payload = {
        "id": str(uuid.uuid4()),
        "name": faker.name(),
        "email": faker.email(),
        "address": faker.address(),
        "phone": faker.phone_number(),
        "company": faker.company(),
    }
    return json.dumps(payload).encode()


def _event(faker: Faker) -> bytes:
    payload = {
        "id": str(uuid.uuid4()),
        "ts": datetime.now(UTC).isoformat(),
        "type": faker.random_element(["login", "logout", "purchase", "click", "view"]),
        "user_id": faker.random_int(min=1000, max=99999),
        "session_id": str(uuid.uuid4()),
        "metadata": {
            "ip": faker.ipv4(),
            "user_agent": faker.user_agent(),
            "country": faker.country_code(),
        },
    }
    return json.dumps(payload).encode()


_GENERATORS: dict[str, Callable[[Faker], bytes]] = {
    "text": _text,
    "user": _user,
    "event": _event,
}

CONTENT_TYPES: tuple[str, ...] = (*_GENERATORS.keys(), "mixed")


def generate(content_type: str, faker: Faker | None = None) -> bytes:
    """Generate a single message payload of the requested type.

    `mixed` picks one of the concrete generators per call using the faker's
    own RNG, so a seeded faker produces a deterministic stream.
    """
    f = faker or _DEFAULT_FAKER
    if content_type == "mixed":
        chosen = f.random_element(list(_GENERATORS.keys()))
        return _GENERATORS[chosen](f)
    if content_type not in _GENERATORS:
        raise ValueError(
            f"Unknown content type: {content_type!r}. "
            f"Expected one of: {', '.join(CONTENT_TYPES)}"
        )
    return _GENERATORS[content_type](f)
