import asyncio
from collections.abc import AsyncIterator
from pathlib import Path

import httpx2
import pytest

from sma.immich_client import ImmichClient
from sma.signal_client import SignalClient
from sma.store import GroupState, Job, JobState, NewJob, ObservedGroup, Store
from sma.uploader import ATTACHMENT_GONE, Uploader
from tests.fake_immich import KEY, FakeAsset, FakeImmich, running_immich
from tests.fake_signal_api import FakeSignalApi, running_fake

ACI = "0a1b2c3d-4e5f-6071-8293-a4b5c6d7e8f9"
SENDER = "11111111-2222-3333-4444-555555555555"
GID = "group.YWJj"
TS = 1766226755654
DESC = "Beach day!\nAlice"


class Harness:
    def __init__(self, store: Store, signal: FakeSignalApi, immich: FakeImmich) -> None:
        self.store = store
        self.signal = signal
        self.immich = immich
        self.album = immich.add_album("Family")
        store.transition_group(GID, GroupState.ACTIVE, album_id=self.album)
        self.signal_client = SignalClient(signal.url)
        self.immich_client = ImmichClient(immich.url, KEY)
        self.uploader = Uploader(self.signal_client, self.immich_client, store, ACI)

    def enqueue(
        self, *ids: str, ts: int = TS, data: bytes | None = None, description: str = DESC
    ) -> list[Job]:
        assert self.signal.blobs is not None
        for i in ids:
            self.signal.blobs[i] = data if data is not None else b"\xff\xd8 photo " + i.encode()
        self.store.enqueue(
            NewJob(i, GID, self.album, SENDER, ts, "image/jpeg", description) for i in ids
        )
        return [self.job(i) for i in ids]

    def job(self, attachment_id: str) -> Job:
        (j,) = [
            j
            for j in self.store.jobs(list(JobState), limit=1000)
            if j.attachment_id == attachment_id
        ]
        return j

    async def process(self, attachment_id: str) -> Job:
        await self.uploader.process(self.job(attachment_id))
        return self.job(attachment_id)

    def album_assets(self) -> list[str]:
        return self.immich.albums[self.album].assets


@pytest.fixture
async def h(tmp_path: Path) -> AsyncIterator[Harness]:
    store = Store(tmp_path / "sma.sqlite3")
    store.sync_groups([ObservedGroup(GID, "abc", "Family", 3, True)])
    async with running_fake() as signal, running_immich() as immich:
        signal.blobs = {}
        harness = Harness(store, signal, immich)
        yield harness
        await harness.signal_client.aclose()
        await harness.immich_client.aclose()
    store.close()


async def test_multi_photo_message_receipt_only_when_all_done(h: Harness) -> None:
    h.enqueue("p1", "p2")
    j1 = await h.process("p1")
    assert j1.state is JobState.DONE
    assert j1.asset_id is not None
    assert h.album_assets() == [j1.asset_id]
    assert h.signal.blobs == {"p2": b"\xff\xd8 photo p2"}  # p1 deleted after album add
    assert h.signal.receipts == []  # p2 still pending

    j2 = await h.process("p2")
    assert j2.state is JobState.DONE
    assert h.signal.receipts == [(SENDER, TS)]
    assert h.job("p1").receipt_sent
    assert j2.receipt_sent
    assert [u["filename"] for u in h.immich.uploads] == ["p1.jpg", "p2.jpg"]
    assert h.immich.uploads[0]["fileCreatedAt"] == "2025-12-20T10:32:35.654Z"
    group = h.store.group(GID)
    assert group is not None
    assert group.last_upload_at is not None
    assert h.signal.calls("POST", "/v1/receipts/") == [f"/v1/receipts/{ACI}"]


async def test_404_after_recorded_album_add_means_already_finished(h: Harness) -> None:
    (job,) = h.enqueue("p1")
    h.store.mark_album_added(job.id, "asset-1")  # a previous run got this far
    assert h.signal.blobs is not None
    h.signal.blobs.clear()  # ... and deleted the attachment, then died
    j = await h.process("p1")
    assert j.state is JobState.DONE
    assert j.asset_id == "asset-1"
    assert h.immich.requests == []
    assert h.signal.receipts == [(SENDER, TS)]


async def test_fresh_job_with_missing_attachment_fails_without_receipt(h: Harness) -> None:
    h.enqueue("p1")
    assert h.signal.blobs is not None
    h.signal.blobs.clear()  # lost before the first run (e.g. deleted as an orphan)
    j = await h.process("p1")
    assert j.state is JobState.FAILED
    assert j.last_error == ATTACHMENT_GONE
    assert h.immich.requests == []
    assert h.signal.receipts == []
    assert h.store.messages_needing_receipt() == []


async def test_trashed_job_retried_after_delete_fails_without_receipt(h: Harness) -> None:
    h.immich.add_asset(b"trashed bytes", trashed=True)
    h.enqueue("p1", data=b"trashed bytes")
    j = await h.process("p1")
    assert j.state is JobState.TRASHED
    assert "p1" not in (h.signal.blobs or {})  # deleted with the trashed verdict
    h.store.retry_job(j.id)  # admin Retry on the Activity page
    j = await h.process("p1")
    assert j.state is JobState.FAILED
    assert j.last_error == ATTACHMENT_GONE
    assert h.album_assets() == []
    assert h.signal.receipts == []
    assert h.store.messages_needing_receipt() == []


async def test_duplicate_reuses_the_asset(h: Harness) -> None:
    existing = h.immich.add_asset(b"same bytes")
    h.enqueue("p1", data=b"same bytes")
    j = await h.process("p1")
    assert j.state is JobState.DONE
    assert j.asset_id == existing.id
    assert h.immich.uploads == []
    assert h.album_assets() == [existing.id]


async def test_trashed_is_never_success(h: Harness) -> None:
    h.immich.add_asset(b"trashed bytes", trashed=True)
    h.enqueue("p1", data=b"trashed bytes")
    h.enqueue("p2")  # same message
    j = await h.process("p1")
    assert j.state is JobState.TRASHED
    assert "p1" not in (h.signal.blobs or {})  # attachment deleted
    assert h.album_assets() == []
    assert (await h.process("p2")).state is JobState.DONE
    assert h.signal.receipts == []  # a trashed job blocks the message's receipt


async def test_album_400_holds_and_retry_after_remap_completes(h: Harness) -> None:
    h.immich.albums.pop(h.album)  # album deleted in Immich
    h.enqueue("p1")
    j = await h.process("p1")
    assert j.state is JobState.HELD
    assert j.asset_id is not None  # uploaded, just not in an album
    assert "p1" in (h.signal.blobs or {})  # kept (I4)
    group = h.store.group(GID)
    assert group is not None
    assert group.album_unavailable
    assert h.signal.receipts == []

    new_album = h.immich.add_album("Family 2")
    h.store.set_group_album(GID, new_album)
    h.store.retry_job(j.id)
    j = await h.process("p1")
    assert j.state is JobState.DONE
    assert h.immich.albums[new_album].assets == [j.asset_id]
    assert len(h.immich.uploads) == 1  # the retry reused the uploaded asset
    assert h.signal.receipts == [(SENDER, TS)]


async def test_viewer_album_holds(h: Harness) -> None:
    viewer = h.immich.add_album("Shared to me", role="viewer")
    h.store.set_group_album(GID, viewer)
    h.store.enqueue([NewJob("p1", GID, viewer, SENDER, TS, "image/jpeg")])
    assert h.signal.blobs is not None
    h.signal.blobs["p1"] = b"x"
    assert (await h.process("p1")).state is JobState.HELD


@pytest.mark.parametrize(
    "fail",
    [
        ("POST", "/api/assets/bulk-upload-check", 503),
        ("POST", "/api/assets", 500),
        ("PUT", "{album}", 502),
        ("GET", "/api/albums", 401),  # not used by the uploader: control, job finishes
    ],
)
async def test_transient_errors_back_off(h: Harness, fail: tuple[str, str, int]) -> None:
    method, path, status = fail
    path = f"/api/albums/{h.album}/assets" if path == "{album}" else path
    h.immich.fail_status[(method, path)] = status
    (before,) = h.enqueue("p1")
    j = await h.process("p1")
    if path == "/api/albums":
        assert j.state is JobState.DONE
        return
    assert j.state is JobState.PENDING
    assert j.attempts == 1
    assert j.next_attempt_at > before.next_attempt_at
    assert j.last_error is not None
    assert str(status) in j.last_error
    assert "p1" in (h.signal.blobs or {})
    assert h.store.next_pending_job() is None  # backing off


async def test_signal_errors_back_off(h: Harness) -> None:
    h.enqueue("p1")
    h.signal.fail_status["/v1/attachments/p1"] = 500
    j = await h.process("p1")
    assert (j.state, j.attempts) == (JobState.PENDING, 1)


async def test_immich_unreachable_backs_off(h: Harness) -> None:
    h.uploader = Uploader(h.signal_client, ImmichClient("http://127.0.0.1:1", KEY), h.store, ACI)
    h.enqueue("p1")
    j = await h.process("p1")
    assert (j.state, j.attempts) == (JobState.PENDING, 1)
    assert "ConnectError" in (j.last_error or "")


async def test_permanent_error_fails(h: Harness) -> None:
    h.immich.fail_status[("POST", "/api/assets")] = 422
    h.enqueue("p1")
    j = await h.process("p1")
    assert j.state is JobState.FAILED
    assert "p1" in (h.signal.blobs or {})
    h.store.retry_job(j.id)
    h.immich.fail_status.clear()
    assert (await h.process("p1")).state is JobState.DONE


async def test_replay_after_crash_between_upload_and_album_add(h: Harness) -> None:
    h.immich.fail_status[("PUT", f"/api/albums/{h.album}/assets")] = 503
    h.enqueue("p1")
    assert (await h.process("p1")).state is JobState.PENDING
    h.immich.fail_status.clear()
    j = await h.process("p1")
    assert j.state is JobState.DONE
    assert len(h.immich.assets) == 1
    assert h.immich.calls("POST", "/api/assets") == 1  # no second upload
    assert h.album_assets() == [j.asset_id]


async def test_replay_after_crash_between_album_add_and_delete(h: Harness) -> None:
    h.enqueue("p1")
    original = h.signal_client.delete_attachment
    calls = 0

    async def crash_once(attachment_id: str) -> None:
        nonlocal calls
        calls += 1
        if calls == 1:
            raise httpx2.ConnectError("killed")  # dies right after the album add
        await original(attachment_id)

    h.signal_client.delete_attachment = crash_once  # type: ignore[method-assign]
    j = await h.process("p1")
    assert j.state is JobState.PENDING
    assert "p1" in (h.signal.blobs or {})
    j = await h.process("p1")
    assert j.state is JobState.DONE
    assert len(h.immich.assets) == 1
    assert h.album_assets() == [j.asset_id]
    assert h.signal.receipts == [(SENDER, TS)]


async def test_replay_after_crash_after_delete_before_done(h: Harness) -> None:
    """Album add recorded, DELETE went through, the process died before ``done``."""
    h.enqueue("p1")
    original = h.signal_client.delete_attachment

    async def delete_then_die(attachment_id: str) -> None:
        await original(attachment_id)
        raise httpx2.ConnectError("killed")

    h.signal_client.delete_attachment = delete_then_die  # type: ignore[method-assign]
    j = await h.process("p1")
    assert j.state is JobState.PENDING
    assert j.album_added_at is not None
    assert "p1" not in (h.signal.blobs or {})
    h.signal_client.delete_attachment = original  # type: ignore[method-assign]
    j = await h.process("p1")  # rerun: 404, but the album add is on record
    assert j.state is JobState.DONE
    assert h.album_assets() == [j.asset_id]
    assert h.signal.receipts == [(SENDER, TS)]


async def test_replay_after_crash_between_delete_and_done(h: Harness) -> None:
    (job,) = h.enqueue("p1")
    await h.uploader.process(job)
    # Pretend the "done" commit was lost: the job is pending again, attachment gone.
    h.store._db.execute("UPDATE jobs SET state = 'pending', receipt_sent = 0")
    j = await h.process("p1")
    assert j.state is JobState.DONE
    assert len(h.immich.assets) == 1
    assert h.signal.receipts == [(SENDER, TS), (SENDER, TS)]  # duplicate receipt is harmless


async def test_receipt_failure_is_retried(h: Harness) -> None:
    h.signal.fail_status[f"/v1/receipts/{ACI}"] = 500
    h.enqueue("p1")
    j = await h.process("p1")
    assert j.state is JobState.DONE  # receipt trouble never undoes a done job
    assert not j.receipt_sent
    assert h.store.messages_needing_receipt() == [(SENDER, TS)]
    h.signal.fail_status.clear()
    await h.uploader.send_owed_receipts()
    assert h.job("p1").receipt_sent
    assert h.store.messages_needing_receipt() == []


async def test_owed_receipt_waits_for_a_wake_not_a_timer(h: Harness) -> None:
    h.signal.fail_status[f"/v1/receipts/{ACI}"] = 503
    h.enqueue("p1")
    task = asyncio.create_task(h.uploader.run())
    h.uploader.wake()
    async with asyncio.timeout(5):
        while not h.signal.receipts:  # noqa: ASYNC110 - state of code under test
            await asyncio.sleep(0.01)
    assert h.uploader._sleep_s() is None  # idle: nothing but a wake-up ends the wait
    h.signal.fail_status.clear()
    await asyncio.sleep(0.1)
    assert h.signal.receipts == [(SENDER, TS)]  # no timer-driven retry
    assert not h.job("p1").receipt_sent
    h.uploader.wake()  # new work arrives
    async with asyncio.timeout(5):
        while not h.job("p1").receipt_sent:  # noqa: ASYNC110 - state of code under test
            await asyncio.sleep(0.01)
    assert h.signal.receipts == [(SENDER, TS), (SENDER, TS)]
    h.uploader.stop()
    await asyncio.wait_for(task, 2)


async def test_refused_receipt_is_recorded_and_not_retried(h: Harness) -> None:
    h.signal.fail_status[f"/v1/receipts/{ACI}"] = 400
    h.enqueue("p1")
    j = await h.process("p1")
    assert j.state is JobState.DONE
    assert (j.receipt_sent, j.receipt_error) == (False, f"HTTP 400 from POST /v1/receipts/{ACI}")
    assert h.store.audit_log()[0].action == "receipt_failed"
    assert h.store.messages_needing_receipt() == []
    h.signal.fail_status.clear()
    await h.uploader.send_owed_receipts()  # e.g. after a restart
    assert h.signal.receipts == [(SENDER, TS)]  # the one refused attempt only


async def test_owed_receipts_stop_at_first_transient_failure(h: Harness) -> None:
    for i, ts in enumerate((TS, TS + 1)):
        (job,) = h.enqueue(f"p{i}", ts=ts)
        h.store.mark_done(job.id, None)
    h.signal.fail_status[f"/v1/receipts/{ACI}"] = 500
    await h.uploader.send_owed_receipts()
    assert h.signal.receipts == [(SENDER, TS)]  # signal-api is down: don't hammer it
    assert h.store.messages_needing_receipt() == [(SENDER, TS), (SENDER, TS + 1)]


async def test_run_loop_wakes_processes_and_stops(h: Harness) -> None:
    task = asyncio.create_task(h.uploader.run())
    await asyncio.sleep(0.05)
    h.enqueue("p1", "p2")
    h.uploader.wake()
    async with asyncio.timeout(5):
        while h.signal.receipts != [(SENDER, TS)]:  # noqa: ASYNC110 - state of code under test
            await asyncio.sleep(0.01)
    h.uploader.stop()
    await asyncio.wait_for(task, 2)
    assert task.exception() is None


async def test_run_sends_owed_receipts_at_startup(h: Harness) -> None:
    (job,) = h.enqueue("p1")
    h.store.mark_done(job.id, None)
    h.uploader.stop()
    await asyncio.wait_for(h.uploader.run(), 2)
    assert h.signal.receipts == [(SENDER, TS)]


# -- reused attachment ids (Signal re-sends and forwards media under the same id) --

OTHER_SENDER = "99999999-8888-7777-6666-555555555555"
GID2 = "group.ZGVm"


def gif_jobs(h: Harness, *messages: tuple[str, str, str, int]) -> list[Job]:
    """One job per (group, album, sender, ts) message, all for attachment "gif"."""
    assert h.signal.blobs is not None
    h.signal.blobs["gif"] = b"GIF video bytes"
    for group, album, sender, ts in messages:
        h.store.enqueue([NewJob("gif", group, album, sender, ts, "video/mp4")])
    return sorted(h.store.jobs(list(JobState)), key=lambda j: j.id)


async def process_id(h: Harness, job_id: int) -> Job:
    job = h.store.job(job_id)
    assert job is not None
    await h.uploader.process(job)
    after = h.store.job(job_id)
    assert after is not None
    return after


async def test_forwarded_to_second_group_one_upload_both_albums(h: Harness) -> None:
    album2 = h.immich.add_album("Cousins")
    h.store.sync_groups([ObservedGroup(GID2, "ZGVm", "Cousins", 2, True)])
    h.store.transition_group(GID2, GroupState.ACTIVE, album_id=album2)
    a, b = gif_jobs(h, (GID, h.album, SENDER, TS), (GID2, album2, OTHER_SENDER, TS + 5000))

    a = await process_id(h, a.id)
    assert a.state is JobState.DONE
    assert h.signal.blobs == {"gif": b"GIF video bytes"}  # b still needs it
    assert h.signal.receipts == [(SENDER, TS)]

    b = await process_id(h, b.id)
    assert b.state is JobState.DONE
    assert b.asset_id == a.asset_id
    assert len(h.immich.uploads) == 1
    assert h.album_assets() == [a.asset_id]
    assert h.immich.albums[album2].assets == [a.asset_id]
    assert h.signal.receipts == [(SENDER, TS), (OTHER_SENDER, TS + 5000)]
    assert h.signal.blobs == {}  # deleted after the last job
    assert h.store.messages_needing_receipt() == []


async def test_resent_in_same_group_no_new_asset_second_receipt(h: Harness) -> None:
    a, b = gif_jobs(h, (GID, h.album, SENDER, TS), (GID, h.album, SENDER, TS + 1000))
    a = await process_id(h, a.id)
    b = await process_id(h, b.id)
    assert (a.state, b.state) == (JobState.DONE, JobState.DONE)
    assert a.asset_id == b.asset_id
    assert len(h.immich.uploads) == 1
    assert h.album_assets() == [a.asset_id]  # the album add "duplicate" is success
    assert h.signal.receipts == [(SENDER, TS), (SENDER, TS + 1000)]
    assert h.signal.blobs == {}


async def test_shared_attachment_kept_while_a_job_is_held(h: Harness) -> None:
    gone = "00000000-0000-0000-0000-00000000dead"
    a, b = gif_jobs(h, (GID, gone, SENDER, TS), (GID, h.album, SENDER, TS + 1000))
    a = await process_id(h, a.id)
    assert a.state is JobState.HELD
    b = await process_id(h, b.id)
    assert b.state is JobState.DONE
    assert h.signal.blobs == {"gif": b"GIF video bytes"}  # the held job still needs it

    h.store.retry_job(a.id)  # remapped to the group's album, then Retry
    a = await process_id(h, a.id)
    assert a.state is JobState.DONE
    assert h.signal.blobs == {}
    assert h.signal.receipts == [(SENDER, TS + 1000), (SENDER, TS)]


async def test_trashed_with_second_pending_job_keeps_the_file(h: Harness) -> None:
    h.immich.add_asset(b"GIF video bytes", trashed=True)
    a, b = gif_jobs(h, (GID, h.album, SENDER, TS), (GID, h.album, SENDER, TS + 1000))
    a = await process_id(h, a.id)
    assert a.state is JobState.TRASHED
    assert h.signal.blobs == {"gif": b"GIF video bytes"}
    b = await process_id(h, b.id)
    assert b.state is JobState.TRASHED
    assert h.signal.blobs == {}
    assert h.signal.receipts == []


# -- asset description ---------------------------------------------------------------


def immich_calls(h: Harness) -> list[tuple[str, str]]:
    return [(m, p.split("/")[2]) for m, p, _ in h.immich.requests]


def asset(h: Harness, asset_id: str | None) -> FakeAsset:
    (a,) = [a for a in h.immich.assets.values() if a.id == asset_id]
    return a


async def test_uploaded_asset_gets_description_before_album_add(h: Harness) -> None:
    h.enqueue("p1")
    j = await h.process("p1")
    assert j.state is JobState.DONE
    assert j.uploaded_at is not None
    assert j.last_error is None
    assert asset(h, j.asset_id).description == DESC
    assert immich_calls(h) == [
        ("POST", "assets"),  # bulk-upload-check
        ("POST", "assets"),
        ("PATCH", "assets"),
        ("PUT", "albums"),
    ]
    assert h.immich.requests[2][1] == f"/api/assets/{j.asset_id}"


async def test_duplicate_keeps_existing_description(h: Harness) -> None:
    existing = h.immich.add_asset(b"forwarded bytes")
    existing.description = "original caption"
    h.enqueue("p1", data=b"forwarded bytes")
    j = await h.process("p1")
    assert j.state is JobState.DONE
    assert j.asset_id == existing.id
    assert j.uploaded_at is None
    assert existing.description == "original caption"
    assert h.immich.calls("PATCH", f"/api/assets/{existing.id}") == 0


async def test_replay_after_crash_between_upload_and_description(h: Harness) -> None:
    (job,) = h.enqueue("p1")
    assert h.signal.blobs is not None
    uploaded = h.immich.add_asset(h.signal.blobs["p1"])  # the upload reached Immich
    h.store.mark_uploaded(job.id, uploaded.id)  # ... was recorded, then the process died
    j = await h.process("p1")
    assert j.state is JobState.DONE
    assert h.immich.uploads == []  # found as a duplicate, not uploaded again
    assert uploaded.description == DESC
    assert h.album_assets() == [uploaded.id]


@pytest.mark.parametrize("status", [400, 401, 403, 404])
async def test_refused_description_does_not_block_archiving(h: Harness, status: int) -> None:
    h.immich.fail_description = status
    h.enqueue("p1")
    j = await h.process("p1")
    assert j.state is JobState.DONE
    assert j.last_error == f"description not set: HTTP {status} from PATCH /api/assets/{j.asset_id}"
    assert h.album_assets() == [j.asset_id]
    assert h.signal.blobs == {}
    assert h.signal.receipts == [(SENDER, TS)]


@pytest.mark.parametrize("status", [500, 503, 408, 429])
async def test_transient_description_error_retries_the_job(h: Harness, status: int) -> None:
    h.immich.fail_description = status
    h.enqueue("p1")
    j = await h.process("p1")
    assert (j.state, j.attempts) == (JobState.PENDING, 1)
    assert j.uploaded_at is not None
    assert h.album_assets() == []
    assert h.signal.receipts == []

    h.immich.fail_description = None
    j = await h.process("p1")  # the backed-off retry
    assert j.state is JobState.DONE
    assert len(h.immich.uploads) == 1
    assert asset(h, j.asset_id).description == DESC
    assert h.signal.receipts == [(SENDER, TS)]


async def test_empty_description_is_skipped(h: Harness) -> None:
    h.enqueue("p1", description="")
    j = await h.process("p1")
    assert j.state is JobState.DONE
    assert ("PATCH", "assets") not in immich_calls(h)
