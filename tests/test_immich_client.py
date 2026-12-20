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
    key_user_id,
    owner_id,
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
    assert writable_albums([mine, edit, view], "me") == [mine, edit]
    assert writable_albums([], "me") == []
    assert writable_albums([edit, view], "alice") == [edit, view]  # alice owns both


def test_writable_albums_fallback_when_me_is_unknown() -> None:
    edit = album("edit", alice="owner", me="editor")
    view = album("view", alice="owner", me="viewer")
    # only alice's albums: alice and me are both in every album, so "me" is
    # ambiguous; an album qualifies only if both may write there
    assert writable_albums([edit, view], None) == [edit]
    edit2 = album("edit2", bob="owner", me="editor")
    assert writable_albums([edit, edit2, view], None) == [edit, edit2]
    assert writable_albums([], None) == []


def test_key_user_id() -> None:
    mine = album("mine", me="owner")
    edit = album("edit", alice="owner", me="editor")
    assert key_user_id([mine, edit], None) == "me"  # the only user in every album
    assert key_user_id([edit], None) is None  # alice or me: ambiguous
    assert key_user_id([edit], "me") == "me"  # learned before (album SMA created)
    assert key_user_id([edit], "bob") is None  # stale: bob isn't in every album
    assert key_user_id([], "me") == "me"
    assert key_user_id([], None) is None


def test_family_viewer_on_every_album() -> None:
    """SMA's own album shared with Alice as viewer, plus Alice's album with SMA as
    editor: Alice is in every album too, so only the learned id finds "me"."""
    created = album("sma", me="owner", alice="viewer")  # as returned by POST /albums...
    assert owner_id(album("sma", me="owner")) == "me"  # ...before it was shared
    alices = album("alices", alice="owner", me="editor")
    theirs = album("theirs", alice="owner", me="viewer")
    albums = [created, alices, theirs]
    assert key_user_id(albums, None) is None
    assert writable_albums(albums, None) == [alices]  # fallback hides SMA's own album
    me = key_user_id(albums, "me")
    assert writable_albums(albums, me) == [created, alices]
    assert owner_id(alices) == "alice"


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
    assert owner_id(created) == ME  # POST /albums: the key's user is the owner
    assert [a.id for a in writable_albums(albums, ME)] == [created.id]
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

    await client.set_description(asset_id, "Beach day!\nAlice")
    await client.set_description(asset_id, "Beach day!\nAlice")  # idempotent
    assert fake.assets[sha].description == "Beach day!\nAlice"
    assert fake.calls("PATCH", f"/api/assets/{asset_id}") == 2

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
