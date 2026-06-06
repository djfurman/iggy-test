"""Unit tests for content generators. These do not require a running Iggy server."""

from __future__ import annotations

import json

import pytest
from faker import Faker

from streaming_iggy.content import CONTENT_TYPES, generate


@pytest.mark.parametrize("content_type", ["text", "user", "event"])
def test_generate_returns_non_empty_bytes(content_type: str) -> None:
    payload = generate(content_type)
    assert isinstance(payload, bytes)
    assert len(payload) > 0


@pytest.mark.parametrize("content_type", ["user", "event"])
def test_json_payloads_decode_to_dicts(content_type: str) -> None:
    decoded = json.loads(generate(content_type))
    assert isinstance(decoded, dict)
    assert decoded


def test_event_has_expected_fields() -> None:
    payload = json.loads(generate("event"))
    for key in ("id", "ts", "type", "user_id", "session_id", "metadata"):
        assert key in payload
    for key in ("ip", "user_agent", "country"):
        assert key in payload["metadata"]


def test_user_has_expected_fields() -> None:
    payload = json.loads(generate("user"))
    for key in ("id", "name", "email", "address", "phone", "company"):
        assert key in payload


def test_unknown_content_type_raises() -> None:
    with pytest.raises(ValueError, match="Unknown content type"):
        generate("not-a-real-type")


def test_text_payload_is_deterministic_with_seed() -> None:
    f1 = Faker()
    f1.seed_instance(42)
    f2 = Faker()
    f2.seed_instance(42)
    # text avoids non-faker sources (uuid, datetime.now), so it's fully reproducible.
    assert generate("text", f1) == generate("text", f2)


def test_mixed_is_advertised_and_produces_output() -> None:
    assert "mixed" in CONTENT_TYPES
    payload = generate("mixed")
    assert isinstance(payload, bytes)
    assert len(payload) > 0
