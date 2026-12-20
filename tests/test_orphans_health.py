from collections.abc import AsyncIterator
from pathlib import Path

import pytest

from sma import orphans
from sma.health import MAX_PENDING_AGE_MS, problems
from sma.signal_client import SignalClient
from sma.store import JobState, NewJob, ObservedGroup, Orphan, Setting, Store
from tests.fake_signal_api import FakeSignalApi, running_fake

ACI = "0a1b2c3d-4e5f-6071-8293-a4b5c6d7e8f9"
DAY = 24 * 3600 * 1000
T0 = 1_766_000_000_000


@pytest.fixture
async def env(tmp_path: Path) -> AsyncIterator[tuple[Store, FakeSignalApi, SignalClient]]:
    store = Store(tmp_path / "sma.sqlite3")
    store.sync_groups([ObservedGroup("group.YQ", "YQ", "G", 2, True)])
    async with running_fake() as fake:
        client = SignalClient(fake.url)
        yield store, fake, client
        await client.aclose()
    store.close()


def job(attachment_id: str) -> NewJob:
    return NewJob(attachment_id, "group.YQ", "alb", "s", 1, "image/jpeg")


def test_observe_orphans_tracks_first_seen(tmp_path: Path) -> None:
    store = Store(tmp_path / "sma.sqlite3")
    store.sync_groups([ObservedGroup("group.YQ", "YQ", "G", 2, True)])
    store.enqueue([job("j1")])
    assert store.observe_orphans(["j1", "o1"], now=T0) == [Orphan("o1", T0)]
    assert store.observe_orphans(["j1", "o1", "o2"], now=T0 + 5) == [
        Orphan("o1", T0),  # first-seen kept
        Orphan("o2", T0 + 5),
    ]
    store.enqueue([job("o2")])  # a late commit: no longer an orphan
    assert store.observe_orphans(["o1", "o2"], now=T0 + 9) == [Orphan("o1", T0)]
    assert store.observe_orphans([], now=T0 + 9) == []  # gone from signal-api
    store.close()


async def test_attachment_of_finished_jobs_only_is_an_orphan(
    env: tuple[Store, FakeSignalApi, SignalClient],
) -> None:
    store, fake, client = env
    fake.blobs = {"gif": b"x"}
    store.enqueue([job("gif"), NewJob("gif", "group.YQ", "alb", "s", 2, "video/mp4")])
    first, second = sorted(store.jobs(list(JobState)), key=lambda j: j.id)
    store.mark_done(first.id, "asset-1")
    store.mark_held(second.id, "album gone")
    assert await orphans.list_orphans(client, store) == []  # the held job needs it
    assert not await orphans.delete_orphan(client, store, "gif")

    store.mark_failed(second.id, "boom")  # now only done/failed jobs reference it
    assert [o.attachment_id for o in await orphans.list_orphans(client, store)] == ["gif"]
    assert await orphans.delete_orphan(client, store, "gif")
    assert fake.blobs == {}


async def test_list_cleanup_and_delete(env: tuple[Store, FakeSignalApi, SignalClient]) -> None:
    store, fake, client = env
    fake.blobs = {"j1": b"x", "old": b"x", "new": b"x"}
    store.enqueue([job("j1")])
    store.observe_orphans(["old"], now=T0)
    listed = await orphans.list_orphans(client, store)
    assert [o.attachment_id for o in listed] == ["old", "new"]

    deleted = await orphans.cleanup(client, store, now=T0 + 7 * DAY + 1)
    assert deleted == ["old"]
    assert sorted(fake.blobs) == ["j1", "new"]  # a job's attachment is never touched

    assert await orphans.delete_orphan(client, store, "new")
    assert not await orphans.delete_orphan(client, store, "j1")  # referenced: refused
    assert sorted(fake.blobs) == ["j1"]
    assert await orphans.list_orphans(client, store) == []


async def test_health(env: tuple[Store, FakeSignalApi, SignalClient]) -> None:
    store, fake, client = env
    assert await problems(store, client) == []  # setup incomplete: DB openable is enough
    assert fake.requests == []

    store.set_setting(Setting.BOT_ACI, ACI)
    assert await problems(store, client) == []  # the default fake lists this ACI

    store.enqueue([job("p1")], now=T0)
    assert await problems(store, client, now=T0 + MAX_PENDING_AGE_MS) == []
    (p,) = await problems(store, client, now=T0 + MAX_PENDING_AGE_MS + 60_000)
    assert "oldest pending job is 31 min old" in p

    fake.accounts = [{"number": "", "aci": "ffffffff-4e5f-6071-8293-a4b5c6d7e8f9"}]
    assert await problems(store, client, now=T0) == ["bot account is not registered in signal-api"]
    fake.fail_status["/v1/accounts"] = 500  # answered, but no account list: not a failure
    assert await problems(store, client, now=T0) == []


async def test_health_signal_api_unreachable_is_not_a_failure(
    env: tuple[Store, FakeSignalApi, SignalClient], caplog: pytest.LogCaptureFixture
) -> None:
    store, _, _ = env
    store.set_setting(Setting.BOT_ACI, ACI)
    down = SignalClient("http://127.0.0.1:1")
    assert await problems(store, down, now=T0) == []
    assert "GET /v1/accounts failed (not a failure)" in caplog.text
    store.enqueue([job("p1")], now=T0)  # the pending-age rule still applies
    (p,) = await problems(store, down, now=T0 + MAX_PENDING_AGE_MS + 60_000)
    assert "oldest pending job" in p
    await down.aclose()
