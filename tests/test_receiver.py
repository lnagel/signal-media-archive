import asyncio
import logging
from collections.abc import AsyncIterator, Callable
from pathlib import Path
from typing import Any

import httpx2
import pytest

from sma.receiver import Receiver
from sma.signal_client import SignalClient
from sma.store import GroupState, JobState, ObservedGroup, Store
from tests.fake_signal_api import CLOSE, FakeSignalApi, running_fake

ACI = "0a1b2c3d-4e5f-6071-8293-a4b5c6d7e8f9"
SENDER = "11111111-2222-3333-4444-555555555555"
ACTIVE_INTERNAL = "YWN0aXZl"
ACTIVE_ID = "group.active"
TS = 1766220000123


def frame(*attachments: dict[str, Any], group: str | None = ACTIVE_INTERNAL, **msg: Any) -> dict:
    data: dict[str, Any] = {"timestamp": TS, "viewOnce": False, "attachments": list(attachments)}
    if group is not None:
        data["groupInfo"] = {"groupId": group, "type": "DELIVER"}
    data.update(msg)
    return {
        "account": ACI,
        "envelope": {"sourceUuid": SENDER, "timestamp": TS, "dataMessage": data},
    }


def att(id: str, content_type: str = "image/jpeg", filename: str | None = None) -> dict:
    return {"id": id, "contentType": content_type, "filename": filename, "isVoiceNote": False}


async def until(cond: Callable[[], bool], limit_s: float = 5.0) -> None:
    """Poll ``cond`` (state owned by the code under test) until true."""
    async with asyncio.timeout(limit_s):
        while not cond():  # noqa: ASYNC110 - polling is the point here
            await asyncio.sleep(0.01)


class Harness:
    def __init__(self, fake: FakeSignalApi, store: Store) -> None:
        self.fake = fake
        self.store = store
        self.signal = SignalClient(fake.url)
        self.syncs = 0
        self.wake = asyncio.Event()
        self.receiver = Receiver(
            self.signal,
            store,
            ACI,
            sync_groups=self.sync,
            wake_uploader=self.wake.set,
            backoff_initial_s=0.05,
            backoff_max_s=0.2,
        )
        self.task: asyncio.Task[None] | None = None

    async def sync(self) -> None:
        self.syncs += 1

    def start(self) -> None:
        self.task = asyncio.create_task(self.receiver.run())

    def jobs(self) -> list[str]:
        return sorted(j.attachment_id for j in self.store.jobs([JobState.PENDING]))


@pytest.fixture
async def h(tmp_path: Path) -> AsyncIterator[Harness]:
    store = Store(tmp_path / "sma.sqlite3")
    store.sync_groups(
        [
            ObservedGroup(ACTIVE_ID, ACTIVE_INTERNAL, "Family", 3, True),
            ObservedGroup("group.paused", "cGF1c2Vk", "Paused", 3, True),
        ]
    )
    store.transition_group(ACTIVE_ID, GroupState.ACTIVE, album_id="album-1")
    store.transition_group("group.paused", GroupState.ACTIVE, album_id="album-2")
    store.transition_group("group.paused", GroupState.PAUSED)
    async with running_fake() as fake:
        harness = Harness(fake, store)
        yield harness
        if harness.task is not None and not harness.task.done():
            harness.task.cancel()
            await asyncio.gather(harness.task, return_exceptions=True)
        await harness.signal.aclose()
    store.close()


async def test_envelopes_become_jobs_and_drops_are_deleted(h: Harness) -> None:
    h.start()
    await until(lambda: len(h.fake.connections) == 1)
    assert h.fake.connections == [ACI]
    assert h.store.last_envelope_at() is None

    h.fake.send(frame(att("p1"), att("v1", "video/mp4"), att("f1", "image/jpeg", "x.jpg")))
    await until(lambda: h.fake.deleted == ["f1"])
    assert h.jobs() == ["p1", "v1"]
    (job,) = [j for j in h.store.jobs([JobState.PENDING]) if j.attachment_id == "p1"]
    assert (job.group_id, job.album_id, job.sender_aci, job.message_ts) == (
        ACTIVE_ID,
        "album-1",
        SENDER,
        TS,
    )
    assert h.wake.is_set()
    assert h.store.last_envelope_at() is not None
    assert h.syncs == 0

    # drops from a paused group, a DM and an unknown group (which also syncs)
    h.fake.send(frame(att("pz"), group="cGF1c2Vk"))
    h.fake.send(frame(att("dm"), group=None))
    h.fake.send(frame(att("u1"), group="dW5rbm93bg=="))
    await until(lambda: h.syncs == 1)
    assert h.fake.deleted == ["f1", "pz", "dm", "u1"]
    assert h.jobs() == ["p1", "v1"]


async def test_deletes_happen_after_commit(h: Harness) -> None:
    seen: list[list[str]] = []
    original = h.signal.delete_attachment

    async def spy(attachment_id: str) -> None:
        seen.append(h.jobs())  # the envelope's jobs are already committed
        await original(attachment_id)

    h.signal.delete_attachment = spy  # type: ignore[method-assign]
    h.start()
    h.fake.send(frame(att("p1"), att("drop", "audio/aac")))
    await until(lambda: len(seen) == 1)
    assert seen == [["p1"]]


async def test_bad_frames_and_failed_delete_are_survived(h: Harness) -> None:
    h.fake.fail_delete.add("bad-del")
    h.start()
    for f in ["not json", "[1, 2]", "{}", '{"envelope": 5}', b"\x00binary"]:
        h.fake.send(f)
    h.fake.send({"envelope": {"sourceUuid": SENDER, "typingMessage": {"action": "STARTED"}}})
    h.fake.send(frame(att("bad-del", "image/svg+xml")))
    h.fake.send(frame(att("p2")))
    await until(lambda: h.jobs() == ["p2"])
    assert h.fake.deleted == ["bad-del"]
    assert len(h.fake.connections) == 1  # never reconnected
    assert h.task is not None
    assert not h.task.done()


async def test_replay_is_idempotent_and_never_deletes_a_jobs_attachment(h: Harness) -> None:
    h.start()
    h.fake.send(frame(att("p1")))
    await until(lambda: h.jobs() == ["p1"])
    h.store.transition_group(ACTIVE_ID, GroupState.PAUSED)
    h.fake.send(frame(att("p1")))  # same envelope again, group now paused
    h.fake.send(frame(att("marker"), group=None))
    await until(lambda: h.fake.deleted == ["marker"])
    assert h.jobs() == ["p1"]


async def test_reused_attachment_id_is_a_new_message(h: Harness) -> None:
    h.start()
    h.fake.send(frame(att("gif", "video/mp4")))
    h.fake.send(frame(att("gif", "video/mp4")))  # replay of the same envelope
    h.fake.send(frame(att("gif", "video/mp4"), timestamp=TS + 1000))  # re-sent
    await until(lambda: len(h.store.jobs([JobState.PENDING])) == 2)
    assert sorted(j.message_ts for j in h.store.jobs([JobState.PENDING])) == [TS, TS + 1000]

    # the same media sent to a paused group: a pending job still needs the file
    h.fake.send(frame(att("gif", "video/mp4"), group="cGF1c2Vk"))
    h.fake.send(frame(att("marker"), group=None))
    await until(lambda: h.fake.deleted == ["marker"])

    # once its jobs are finished, a dropped copy is deleted like any other
    for j in h.store.jobs([JobState.PENDING]):
        h.store.mark_done(j.id, "asset-1")
    h.fake.send(frame(att("gif", "video/mp4"), group="cGF1c2Vk"))
    await until(lambda: h.fake.deleted == ["marker", "gif"])
    assert len(h.store.jobs(list(JobState))) == 2


async def test_reconnects_after_server_drop(h: Harness) -> None:
    h.start()
    await until(lambda: len(h.fake.connections) == 1)
    h.fake.send(CLOSE)
    await until(lambda: len(h.fake.connections) == 2)
    h.fake.send(frame(att("after")))
    await until(lambda: h.jobs() == ["after"])


async def test_reconnects_when_server_is_down_at_first(
    tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    caplog.set_level(logging.DEBUG, logger="sma.receiver")
    store = Store(tmp_path / "sma.sqlite3")
    signal = SignalClient("http://127.0.0.1:1")  # nothing listens there
    receiver = Receiver(
        signal,
        store,
        ACI,
        sync_groups=lambda: asyncio.sleep(0),
        wake_uploader=lambda: None,
        backoff_initial_s=0.01,
        backoff_max_s=0.02,
    )
    task = asyncio.create_task(receiver.run())
    await asyncio.sleep(0.2)
    assert not task.done()  # keeps retrying
    receiver.stop()
    await asyncio.wait_for(task, 2)
    await signal.aclose()
    store.close()
    failures = [r for r in caplog.records if "not reachable" in r.getMessage()]
    assert len(failures) > 2
    assert all(r.exc_info is None for r in failures)  # one line each, no traceback
    assert [r.levelno for r in failures] == [logging.WARNING] + [logging.DEBUG] * (
        len(failures) - 1
    )
    assert failures[0].getMessage().startswith("receive: signal-api not reachable (ConnectError)")


async def test_recovery_logs_connected_and_syncs_if_startup_sync_failed(
    h: Harness, caplog: pytest.LogCaptureFixture
) -> None:
    caplog.set_level(logging.INFO, logger="sma.receiver")
    attempts = 0
    original = h.signal.receive

    def flaky(aci: str) -> Any:
        nonlocal attempts
        attempts += 1
        if attempts <= 3:
            raise httpx2.ConnectError("All connection attempts failed")
        return original(aci)

    h.signal.receive = flaky  # type: ignore[method-assign]
    receiver = Receiver(
        h.signal,
        h.store,
        ACI,
        sync_groups=h.sync,
        wake_uploader=h.wake.set,
        backoff_initial_s=0.01,
        backoff_max_s=0.02,
        sync_on_connect=True,
    )
    h.task = asyncio.create_task(receiver.run())
    await until(lambda: h.syncs == 1)
    assert len(h.fake.connections) == 1
    assert "receive: connected after 3 failed attempt(s)" in caplog.messages
    warnings = [r for r in caplog.records if r.levelno == logging.WARNING]
    assert len(warnings) == 1  # the repeats were DEBUG

    h.fake.send(CLOSE)  # a reconnect doesn't sync again once the sync succeeded
    await until(lambda: len(h.fake.connections) == 2)
    await asyncio.sleep(0.05)
    assert h.syncs == 1


async def test_no_sync_on_connect_by_default(h: Harness) -> None:
    h.start()
    await until(lambda: len(h.fake.connections) == 1)
    await asyncio.sleep(0.05)
    assert h.syncs == 0


async def test_update_envelope_triggers_sync(h: Harness) -> None:
    h.start()
    f = frame()
    f["envelope"]["dataMessage"]["groupInfo"]["type"] = "UPDATE"
    h.fake.send(f)
    await until(lambda: h.syncs == 1)


async def test_stop_returns_cleanly(h: Harness, caplog: pytest.LogCaptureFixture) -> None:
    h.start()
    await until(lambda: len(h.fake.connections) == 1)
    h.fake.send(frame(att("p1")))
    await until(lambda: h.jobs() == ["p1"])
    h.receiver.stop()
    assert h.task is not None
    await asyncio.wait_for(h.task, 2)
    assert h.task.exception() is None
    assert "connection lost" not in caplog.text  # a clean stop, not an error path
    # stopped receiving: a later frame is not consumed into a job
    h.fake.send(frame(att("late")))
    await asyncio.sleep(0.1)
    assert h.jobs() == ["p1"]


async def test_stop_lets_the_envelope_in_hand_finish(h: Harness) -> None:
    gate = asyncio.Event()

    async def slow_sync() -> None:
        h.syncs += 1
        await gate.wait()

    h.receiver._sync_groups = slow_sync
    h.start()
    h.fake.send(frame(att("u1"), group="dW5rbm93bg=="))
    await until(lambda: h.syncs == 1)
    h.receiver.stop()
    await asyncio.sleep(0.05)
    assert h.task is not None
    assert not h.task.done()  # still finishing the envelope
    gate.set()
    await asyncio.wait_for(h.task, 2)
    assert h.fake.deleted == ["u1"]


async def test_cancel_returns_cleanly(h: Harness) -> None:
    h.start()
    await until(lambda: len(h.fake.connections) == 1)
    assert h.task is not None
    h.task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await asyncio.wait_for(h.task, 2)
