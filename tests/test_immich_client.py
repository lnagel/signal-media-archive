from collections.abc import AsyncIterator

import httpx2
import pytest

from sma.immich_client import (
    Album,
    AlbumUnavailable,
    Check,
    CheckAction,
    ImmichClient,
    iso_utc,
    upload_filename,
    writable_albums,
)
from tests.fake_immich import KEY, ME, OTHER, FakeImmich, running_immich


def test_upload_filename() -> None:
    assert upload_filename("abc123", "image/jpeg") == "abc123.jpg"
    assert upload_filename("abc123.jpg", "image/jpeg") == "abc123.jpg"
    assert upload_filename("v", "video/quicktime") == "v.mov"
    assert upload_filename("v", "video/mp4") == "v.mp4"


def test_iso_utc() -> None:
    assert iso_utc(1766226755654) == "2025-12-20T10:32:35.654Z"
    assert iso_utc(0) == "1970-01-01T00:00:00.000Z"


def album(id: str, **users: str) -> Album:
    return Album(id, id, 0, users)


def test_writable_albums() -> None:
    mine = album("mine", me="owner")
    edit = album("edit", alice="owner", me="editor")
    view = album("view", alice="owner", me="viewer")
    assert writable_albums([mine, edit, view]) == [mine, edit]
    assert writable_albums([]) == []
    # only alice's albums: alice and me are both in every album, so "me" is
    # ambiguous; an album qualifies only if both may write there
    assert writable_albums([edit, view]) == [edit]
    edit2 = album("edit2", bob="owner", me="editor")
    assert writable_albums([edit, edit2, view]) == [edit, edit2]


@pytest.fixture
async def fake() -> AsyncIterator[FakeImmich]:
    async with running_immich() as f:
        yield f


@pytest.fixture
async def client(fake: FakeImmich) -> AsyncIterator[ImmichClient]:
    c = ImmichClient(fake.url + "/api/", KEY)
    yield c
    await c.aclose()


async def test_calls_and_headers(fake: FakeImmich, client: ImmichClient) -> None:
    viewer = fake.add_album("viewer", role="viewer")
    created = await client.create_album("Family")
    assert created.users == {ME: "owner"}
    albums = await client.albums()
    assert {a.name for a in albums} == {"viewer", "Family"}
    assert [a.id for a in writable_albums(albums)] == [created.id]
    assert next(a for a in albums if a.id == viewer).users == {OTHER: "owner", ME: "viewer"}

    assert await client.check("00" * 20) == Check(CheckAction.ACCEPT)
    asset_id = await client.upload(b"\xff\xd8photo", "p1.jpg", 1766226755654)
    (up,) = fake.uploads
    assert up == {
        "filename": "p1.jpg",
        "fileCreatedAt": "2025-12-20T10:32:35.654Z",
        "fileModifiedAt": "2025-12-20T10:32:35.654Z",
        "size": 7,
    }  # v4: no deviceAssetId / deviceId
    sha = next(iter(fake.assets))
    assert await client.check(sha) == Check(CheckAction.DUPLICATE, asset_id)
    fake.assets[sha].trashed = True
    assert (await client.check(sha)).action is CheckAction.TRASHED

    await client.add_to_album(created.id, asset_id)
    await client.add_to_album(created.id, asset_id)  # duplicate counts as success
    assert fake.albums[created.id].assets == [asset_id]
    with pytest.raises(AlbumUnavailable, match=r"no albumAsset\.create access"):
        await client.add_to_album(viewer, asset_id)
    with pytest.raises(AlbumUnavailable, match="Album not found"):
        await client.add_to_album("00000000-0000-4000-8000-000000000000", asset_id)

    for _method, _path, headers in fake.requests:
        assert headers["x-api-key"] == KEY
        assert "cookie" not in headers  # server set one on every response


async def test_a_default_client_would_send_the_cookie(fake: FakeImmich) -> None:
    """Control for the cookie assertion above: the fake's cookie is replayable."""
    async with httpx2.AsyncClient(base_url=fake.url, trust_env=False) as c:
        await c.get("/api/albums", headers={"x-api-key": KEY})
        await c.get("/api/albums", headers={"x-api-key": KEY})
    assert "immich_access_token" in fake.requests[-1][2].get("cookie", "")


async def test_errors_raise(fake: FakeImmich) -> None:
    bad = ImmichClient(fake.url, "wrong")
    with pytest.raises(httpx2.HTTPStatusError):
        await bad.albums()
    await bad.aclose()
