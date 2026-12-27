"""Called only from explorer-live.mjs with disposable local identities."""
import asyncio
import json
import os
import sys
from pathlib import Path
from pydantic import ValidationError

LEGACY_MISSING_EXPIRY_SDKS = frozenset({"11.26.1", "11.26.2", "11.26.3"})


def send_durable_message(client, sdk_version, recipient, question, key):
    try:
        receipt = client.message_send(recipient, question, key)
    except ValidationError as exc:
        # Only this legacy range needs same-key recovery after a
        # successful durable send. Don't excuse a newer SDK regression.
        if sdk_version not in LEGACY_MISSING_EXPIRY_SDKS:
            raise
        error, = exc.errors()
        assert error["loc"] == ("expires_at",) and error["type"] == "missing"
        assert error["input"]["retention"] == "durable_until_handled"
        mid = error["input"]["message_id"]
        assert isinstance(mid, str) and mid.startswith("msg-")
        return dict(id=mid, outcome="missing expiry rejected")
    assert receipt.retention == "durable_until_handled" and receipt.expires_at is None
    assert not receipt.idempotent_replay
    return dict(id=receipt.message_id, outcome="accepted")


if __name__ == "__main__":
    if not __debug__:
        raise RuntimeError("Run this check with Python assertions enabled")

    src, phase, recipient = sys.argv[1:]
    sys.path.insert(0, src)
    from sage_sdk import AgentIdentity, AsyncSageClient, SageClient
    import sage_sdk

    assert Path(sage_sdk.__file__).resolve().is_relative_to(Path(src).resolve())
    assert phase in {"send", "recover", "reply", "verify", "timed", "fresh"}
    assert Path.cwd() == Path(os.environ["SAGE_HOME"]).resolve()
    url = os.environ["SAGE_API_URL"]
    assert url.startswith("http://127.0.0.1:")
    sender = AgentIdentity.from_file("agents/mynah/agent.key")
    receiver = AgentIdentity.from_file("agents/review/agent.key")
    assert receiver.agent_id == recipient
    question = "Observatory sample 121"
    answer = "Sample accepted 121"
    key = "sdk-sample-121"

    async def exercise():
        with SageClient(base_url=url, identity=sender) as client:
            if phase == "timed":
                timed = client.message_send(recipient, "Timed sample", "sdk-timed", ttl_minutes=60)
                assert timed.expires_at and not timed.idempotent_replay
                return dict(id=timed.message_id)

            if phase == "fresh":
                timed = client.message_send(recipient, "Timed sample", "sdk-timed", ttl_minutes=60)
                assert timed.idempotent_replay and timed.expires_at and timed.retention is None
                durable = client.message_send(recipient, "Durable sample", "sdk-fresh")
                assert durable.retention == "durable_until_handled" and durable.expires_at is None
                assert durable.message_id != timed.message_id and not durable.idempotent_replay
                return dict(id=timed.message_id)

            if phase == "send":
                return send_durable_message(
                    client, sage_sdk.__version__, recipient, question, key
                )

            if phase == "verify":
                item, = client.pipe_results().items
                assert item.result == answer and item.replied_by == recipient
                assert not item.payload
                assert client.message_status(item.pipe_id).workflow_status == "completed"
                return dict(id=item.pipe_id)

            receipt = client.message_send(recipient, question, key)
            assert receipt.idempotent_replay and receipt.expires_at is None
            assert receipt.retention == "durable_until_handled"
            mid = receipt.message_id
            assert client.pipe_send(question, to_agent=recipient, idempotency_key=key).pipe_id == mid
            assert client.message_status(mid).workflow_status == "pending"

        async with AsyncSageClient(base_url=url, identity=sender) as client:
            replay = await client.message_send(recipient, question, key)
            assert replay.message_id == mid and replay.idempotent_replay
            assert replay.retention == receipt.retention

        async with AsyncSageClient(base_url=url, identity=receiver) as client:
            item, = (await client.pipe_inbox()).items
            assert item.pipe_id == mid
            if phase == "reply":
                batch = await client.messages_receive("sample-batch")
                claimed, = batch.items
                assert claimed.message_id == mid and claimed.payload == question
                retry = await client.messages_receive("sample-batch")
                assert retry.idempotent_replay and retry.items == batch.items
                await client.message_mark_read(mid)
                await client.message_reply(mid, answer)
                assert (await client.message_reply(mid, answer)).idempotent_replay
                assert not (await client.pipe_results()).items
        return dict(id=mid)

    print(json.dumps({"sdk_version": sage_sdk.__version__, **asyncio.run(exercise())}))
