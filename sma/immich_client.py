"""Async client for Immich v4: exactly the 6 calls SMA uses (spec "Immich side",
plus the owner-approved asset description).

| Call | Permission |
|---|---|
| ``GET /api/albums`` | ``album.read`` |
| ``POST /api/albums`` | ``album.create`` |
| ``POST /api/assets/bulk-upload-check`` | ``asset.upload`` |
| ``POST /api/assets`` | ``asset.upload`` |
| ``PATCH /api/assets/{id}`` | ``asset.update`` |
| ``PUT /api/albums/{id}/assets`` | ``albumAsset.create`` |

Authenticates with the ``x-api-key`` header only and **never sends cookies**:
the client's cookie jar refuses to store any. HTTP errors raise
``httpx2.HTTPStatusError`` unless a method documents otherwise.
"""

import datetime as dt
from dataclasses import dataclass
from enum import StrEnum
from http.cookiejar import CookieJar, DefaultCookiePolicy
from typing import Any
from urllib.parse import quote

import httpx2

TIMEOUT = httpx2.Timeout(300.0, connect=10.0)  # uploads of large videos take a while

WRITABLE_ROLES = frozenset({"owner", "editor"})

_EXTENSIONS = {
    "image/jpeg": ".jpg",
    "image/png": ".png",
    "image/webp": ".webp",
    "image/heic": ".heic",
    "image/heif": ".heif",
    "video/mp4": ".mp4",
    "video/quicktime": ".mov",
}


def upload_filename(attachment_id: str, content_type: str) -> str:
    """Attachment id plus the extension of its content type (unless it has it already)."""
    ext = _EXTENSIONS.get(content_type, "")
    return attachment_id if attachment_id.lower().endswith(ext) else attachment_id + ext


def iso_utc(ts_ms: int) -> str:
    """Unix milliseconds as ISO-8601 UTC, e.g. ``2026-12-20T10:32:35.654Z``."""
    t = dt.datetime.fromtimestamp(ts_ms / 1000, tz=dt.UTC)
    return t.strftime("%Y-%m-%dT%H:%M:%S.") + f"{ts_ms % 1000:03d}Z"


class CheckAction(StrEnum):
    ACCEPT = "accept"  # not in Immich: upload it
    DUPLICATE = "duplicate"  # already in Immich: reuse ``asset_id``
    TRASHED = "trashed"  # an earlier copy is in Immich's trash (I6)


@dataclass(frozen=True, slots=True)
class Check:
    action: CheckAction
    asset_id: str | None = None


@dataclass(frozen=True, slots=True)
class Album:
    id: str
    name: str
    asset_count: int
    users: dict[str, str]  # user id -> role ("owner", "editor", "viewer")


class AlbumUnavailable(Exception):
    """``PUT /albums/{id}/assets`` gave 400: album gone or no longer writable."""


class ImmichRejected(Exception):
    """Immich refused the asset for good (e.g. unsupported format). Not retried."""


def _album(a: dict[str, Any]) -> Album:
    return Album(
        id=a["id"],
        name=a.get("albumName") or "",
        asset_count=int(a.get("assetCount") or 0),
        users={u["user"]["id"]: u["role"] for u in a.get("albumUsers") or []},
    )


def owner_id(album: Album) -> str | None:
    """The album's owner. Immich v4 has no ``ownerId``; the owner is in ``albumUsers``."""
    return next((u for u, role in album.users.items() if role == "owner"), None)


def key_user_id(albums: list[Album], known: str | None) -> str | None:
    """The id of the Immich user the API key belongs to, or None if not yet known.

    Immich v4's ``GET /albums`` has no "me" field (and ignores ``?shared=``), but
    it returns only albums the key's user owns or is shared into, so that user
    is in every album's ``albumUsers``. ``known`` (learned before, e.g. as the
    owner of an album SMA created) is kept while it is still in every album.
    Otherwise the user is known only if exactly one user is in every album,
    e.g. once any album has signal-archive as its only member.
    """
    if not albums:
        return known
    common = set(albums[0].users).intersection(*(a.users for a in albums[1:]))
    if known is not None and known in common:
        return known
    return next(iter(common)) if len(common) == 1 else None


def writable_albums(albums: list[Album], me: str | None) -> list[Album]:
    """Albums the key's user ``me`` may add assets to (owner or editor), for the picker.

    With ``me`` unknown (see ``key_user_id``) the safe fallback applies: an
    album qualifies only if *every* user in all albums is owner or editor
    there. That never offers an album the key can't write to, but it may hide
    some until SMA learns its user id (the first "create new album" does that).
    """
    if me is not None:
        return [a for a in albums if a.users.get(me) in WRITABLE_ROLES]
    if not albums:
        return []
    common = set(albums[0].users).intersection(*(a.users for a in albums[1:]))
    return [a for a in albums if common and all(a.users[u] in WRITABLE_ROLES for u in common)]


def _base_url(url: str) -> str:
    """Accept ``https://immich.example`` as well as ``https://immich.example/api``."""
    return url.rstrip("/").removesuffix("/api") + "/api"


class ImmichClient:
    def __init__(
        self, url: str, api_key: str, *, transport: httpx2.AsyncBaseTransport | None = None
    ) -> None:
        self._http = httpx2.AsyncClient(
            base_url=_base_url(url),
            headers={"x-api-key": api_key, "accept": "application/json"},
            cookies=httpx2.Cookies(CookieJar(DefaultCookiePolicy(allowed_domains=[]))),
            timeout=TIMEOUT,
            trust_env=False,
            transport=transport,
        )

    async def aclose(self) -> None:
        await self._http.aclose()

    async def albums(self) -> list[Album]:
        """``GET /api/albums``: the key's user's own and shared albums. Also the connection test."""
        r = await self._http.get("/albums")
        r.raise_for_status()
        return [_album(a) for a in r.json()]

    async def create_album(self, name: str) -> Album:
        """``POST /api/albums``."""
        r = await self._http.post("/albums", json={"albumName": name})
        r.raise_for_status()
        return _album(r.json())

    async def check(self, sha1_hex: str) -> Check:
        """``POST /api/assets/bulk-upload-check`` for one asset by SHA-1."""
        body = {"assets": [{"id": sha1_hex, "checksum": sha1_hex}]}
        r = await self._http.post("/assets/bulk-upload-check", json=body)
        r.raise_for_status()
        (res,) = r.json()["results"]
        if res["action"] == "accept":
            return Check(CheckAction.ACCEPT)
        if res.get("reason") == "duplicate":
            if res.get("isTrashed"):
                return Check(CheckAction.TRASHED, res.get("assetId"))
            return Check(CheckAction.DUPLICATE, res["assetId"])
        raise ImmichRejected(f"bulk-upload-check rejected: {res.get('reason')}")

    async def upload(self, data: bytes, filename: str, taken_at_ms: int) -> str:
        """``POST /api/assets`` (multipart). Returns the asset id (new or duplicate).

        Immich v4's upload DTO has no ``deviceAssetId``/``deviceId``; none are sent.
        """
        when = iso_utc(taken_at_ms)
        r = await self._http.post(
            "/assets",
            data={"filename": filename, "fileCreatedAt": when, "fileModifiedAt": when},
            files={"assetData": (filename, data, "application/octet-stream")},
        )
        r.raise_for_status()
        return r.json()["id"]

    async def set_description(self, asset_id: str, description: str) -> None:
        """``PATCH /api/assets/{id}`` with ``{"description": ...}``. Idempotent."""
        r = await self._http.patch(
            f"/assets/{quote(asset_id, safe='')}", json={"description": description}
        )
        r.raise_for_status()

    async def add_to_album(self, album_id: str, asset_id: str) -> None:
        """``PUT /api/albums/{id}/assets``. Already in the album counts as success.

        Raises ``AlbumUnavailable`` on 400 and ``ImmichRejected`` for any other
        per-asset error.
        """
        r = await self._http.put(
            f"/albums/{quote(album_id, safe='')}/assets", json={"ids": [asset_id]}
        )
        if r.status_code == 400:
            raise AlbumUnavailable(_message(r))
        r.raise_for_status()
        for item in r.json():
            if not item.get("success") and item.get("error") != "duplicate":
                raise ImmichRejected(f"album add: {item.get('error')}")


def _message(r: httpx2.Response) -> str:
    try:
        body = r.json()
    except ValueError:
        return r.text
    return str(body.get("message") or r.text) if isinstance(body, dict) else r.text
