"""Opt-in contract test against a real Immich v4 (spec: CI contract test for the 5 calls).

Runs only when ``SMA_IT_IMMICH_URL`` and ``SMA_IT_IMMICH_KEY`` are set, e.g.::

    SMA_IT_IMMICH_URL=http://localhost:2283 SMA_IT_IMMICH_KEY=... uv run pytest -k integration

It creates an album named ``sma-it <random>`` and uploads one tiny JPEG to it.
signal-api is the in-process fake; the real one is never contacted.
"""

import hashlib
import os
import uuid
from collections.abc import AsyncIterator
from pathlib import Path

import pytest

from sma.immich_client import (
    CheckAction,
    ImmichClient,
    key_user_id,
    owner_id,
    writable_albums,
)
from sma.signal_client import SignalClient
from sma.store import GroupState, JobState, NewJob, ObservedGroup, Store
from sma.uploader import Uploader
from tests.fake_signal_api import running_fake

URL = os.environ.get("SMA_IT_IMMICH_URL", "")
KEY = os.environ.get("SMA_IT_IMMICH_KEY", "")
ACI = "0a1b2c3d-4e5f-6071-8293-a4b5c6d7e8f9"
SENDER = "11111111-2222-3333-4444-555555555555"
GID = "group.aXQ="

pytestmark = pytest.mark.skipif(
    not (URL and KEY), reason="set SMA_IT_IMMICH_URL and SMA_IT_IMMICH_KEY to run"
)


def unique_jpeg() -> bytes:
    """The committed 8x8 JPEG with a random COM segment, so each run is a new asset."""
    base = (Path(__file__).parent / "fixtures" / "tiny.jpg").read_bytes()
    comment = f"sma-it {uuid.uuid4()}".encode()
    segment = b"\xff\xfe" + (len(comment) + 2).to_bytes(2, "big") + comment
    return base[:2] + segment + base[2:]  # after SOI


@pytest.fixture
async def immich() -> AsyncIterator[ImmichClient]:
    c = ImmichClient(URL, KEY)
    yield c
    await c.aclose()


async def test_integration_upload_album_and_duplicate(immich: ImmichClient, tmp_path: Path) -> None:
    album = await immich.create_album(f"sma-it {uuid.uuid4().hex[:8]}")
    me = owner_id(album)  # v4: no ownerId; the creator is the "owner" in albumUsers
    assert me is not None
    assert album.users == {me: "owner"}
    albums = await immich.albums()
    assert all(me in a.users for a in albums)  # GET /albums: only albums "me" is in
    assert key_user_id(albums, me) == me
    writable = writable_albums(albums, me)
    assert album.id in {a.id for a in writable}
    assert all(a.users[me] in ("owner", "editor") for a in writable)

    data = unique_jpeg()
    store = Store(tmp_path / "sma.sqlite3")
    store.sync_groups([ObservedGroup(GID, "it", "IT", 2, True)])
    store.transition_group(GID, GroupState.ACTIVE, album_id=album.id)
    async with running_fake() as fake:
        fake.blobs = {"it1.jpg": data, "it2": data}  # same bytes: the 2nd is a duplicate
        signal = SignalClient(fake.url)
        uploader = Uploader(signal, immich, store, ACI)
        store.enqueue([NewJob("it1.jpg", GID, album.id, SENDER, 1766226755654, "image/jpeg")])
        store.enqueue([NewJob("it2", GID, album.id, SENDER, 1766226755999, "image/jpeg")])
        for _ in range(2):
            job = store.next_pending_job()
            assert job is not None
            await uploader.process(job)
        await signal.aclose()

    done = store.jobs([JobState.DONE])
    assert len(done) == 2, [(j.state, j.last_error) for j in store.jobs(list(JobState))]
    assert done[0].asset_id == done[1].asset_id  # the re-upload took the duplicate path
    assert fake.blobs == {}
    assert sorted(fake.receipts) == [(SENDER, 1766226755654), (SENDER, 1766226755999)]
    check = await immich.check(hashlib.sha1(data, usedforsecurity=False).hexdigest())
    assert check.action is CheckAction.DUPLICATE
    assert check.asset_id == done[0].asset_id
    # uploading the same bytes again returns the existing asset; album add is idempotent
    assert await immich.upload(data, "again.jpg", 1766226755654) == check.asset_id
    await immich.add_to_album(album.id, check.asset_id)
    (after,) = [a for a in await immich.albums() if a.id == album.id]
    assert after.asset_count == 1
    store.close()
