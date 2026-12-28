#!/usr/bin/env python3
"""Verify the installed Python SDK distribution parses durable message receipts."""

from __future__ import annotations

import sys
from importlib import metadata

import sage_sdk
from packaging.version import Version
from pydantic import ValidationError
from sage_sdk.models import MessageSendResponse

PACKAGE_NAME = "sage-agent-sdk"


def fail(message: str) -> None:
    raise SystemExit(f"Python SDK wheel verification failed: {message}")


def main() -> int:
    if len(sys.argv) != 2:
        print(
            "usage: verify-python-sdk-wheel.py <expected-version>",
            file=sys.stderr,
        )
        return 2
    expected_version = sys.argv[1]
    if sage_sdk.__version__ != expected_version:
        fail(
            f"sage_sdk.__version__ is {sage_sdk.__version__!r}, "
            f"expected {expected_version!r}"
        )
    installed_version = metadata.version(PACKAGE_NAME)
    # setuptools writes PEP 440 metadata (12.0.0-beta.4 → 12.0.0b4).
    # Do not relax the exact tag check on the imported SDK above.
    wheel_version = str(Version(expected_version))
    if installed_version != wheel_version:
        fail(
            f"{PACKAGE_NAME} distribution version is {installed_version!r}, "
            f"expected {wheel_version!r}"
        )

    fresh = MessageSendResponse.model_validate(
        {
            "message_id": "msg-durable-smoke",
            "status": "pending",
            "expires_at": None,
            "retention": "durable_until_handled",
            "idempotent_replay": False,
        }
    )
    if fresh.expires_at is not None or fresh.retention != "durable_until_handled":
        fail("durable receipt did not preserve its retention and null expiry")

    replay = MessageSendResponse.model_validate(
        {
            "message_id": "msg-durable-smoke",
            "status": "pending",
            "retention": "durable_until_handled",
            "idempotent_replay": True,
        }
    )
    if replay.message_id != fresh.message_id or replay.idempotent_replay is not True:
        fail("durable idempotent replay did not preserve message_id and replay state")

    timed = MessageSendResponse.model_validate(
        {
            "message_id": "msg-timed-smoke",
            "status": "pending",
            "expires_at": "2026-08-02T10:00:00Z",
            "retention": None,
        }
    )
    if timed.expires_at is None or timed.expires_at.year != 2026 or timed.retention is not None:
        fail("timed receipt did not preserve its expiry and null retention")
    if timed.idempotent_replay is not False:
        fail("timed receipt did not default idempotent_replay to false")

    ambiguous = [
        ("missing lifetime", {}),
        ("null expiry without retention", {"expires_at": None}),
        ("unknown retention", {"retention": "transient"}),
        (
            "both expiry and retention",
            {
                "expires_at": "2026-08-02T10:00:00Z",
                "retention": "durable_until_handled",
            },
        ),
    ]
    for label, lifetime in ambiguous:
        try:
            MessageSendResponse.model_validate(
                {"message_id": "msg-invalid-smoke", "status": "pending", **lifetime}
            )
        except ValidationError:
            continue
        fail(f"ambiguous lifetime accepted: {label}")

    print(
        f"Python SDK wheel verified: package={PACKAGE_NAME} "
        f"version={expected_version} durable_receipts=true ambiguous_lifetimes_rejected=true"
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
