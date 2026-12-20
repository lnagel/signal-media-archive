"""A tiny in-process fake of the 6 Immich v4 calls SMA uses (shapes as in the lab v4)."""

import hashlib
import uuid
from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager
from dataclasses import dataclass, field
from typing import Any

from starlette.applications import Starlette
from starlette.datastructures import UploadFile
from starlette.requests import Request
from starlette.responses import JSONResponse, Response
from starlette.routing import Route

from tests.fake_signal_api import serving

KEY = "test-key"
ME = "8d27d092-0000-4000-8000-000000000001"
OTHER = "45379789-0000-4000-8000-000000000002"


@dataclass
class FakeAsset:
    id: str
    checksum: str
    filename: str
    created_at: str
    modified_at: str
    trashed: bool = False
    description: str = ""


@dataclass
class FakeAlbum:
    id: str
    name: str
    users: dict[str, str]  # user id -> role
    assets: list[str] = field(default_factory=list)


@dataclass
class FakeImmich:
    albums: dict[str, FakeAlbum] = field(default_factory=dict)
    assets: dict[str, FakeAsset] = field(default_factory=dict)  # by sha1 hex
    requests: list[tuple[str, str, dict[str, str]]] = field(default_factory=list)  # + headers
    uploads: list[dict[str, Any]] = field(default_factory=list)  # multipart fields seen
    fail_status: dict[tuple[str, str], int] = field(default_factory=dict)  # (method, path)
    fail_description: int | None = None  # status for every PATCH /api/assets/{id}
    url: str = ""

    def add_album(self, name: str, role: str = "owner", album_id: str | None = None) -> str:
        users = {ME: role} if role == "owner" else {OTHER: "owner", ME: role}
        a = FakeAlbum(album_id or str(uuid.uuid4()), name, users)
        self.albums[a.id] = a
        return a.id

    def add_asset(self, data: bytes, *, trashed: bool = False) -> FakeAsset:
        sha = hashlib.sha1(data, usedforsecurity=False).hexdigest()
        a = FakeAsset(str(uuid.uuid4()), sha, "seed.jpg", "", "", trashed)
        self.assets[sha] = a
        return a

    def calls(self, method: str, path: str) -> int:
        return sum(1 for m, p, _ in self.requests if m == method and p == path)

    def _album_json(self, a: FakeAlbum) -> dict[str, Any]:
        return {
            "id": a.id,
            "albumName": a.name,
            "assetCount": len(a.assets),
            "shared": len(a.users) > 1,
            "albumUsers": [
                {"user": {"id": u, "email": f"{u[:4]}@lab.test", "name": u[:4]}, "role": r}
                for u, r in a.users.items()
            ],
        }

    async def _handle(self, request: Request) -> Response:
        method, path = request.method, request.url.path
        self.requests.append((method, path, dict(request.headers)))
        if request.headers.get("x-api-key") != KEY:
            return JSONResponse({"message": "Invalid API key"}, status_code=401)
        if (status := self.fail_status.get((method, path))) is not None:
            return JSONResponse({"message": "boom"}, status_code=status)
        r = await self._route(request, method, path)
        r.set_cookie("immich_access_token", "cookie-from-server")  # must never come back
        return r

    async def _route(self, request: Request, method: str, path: str) -> Response:
        if (method, path) == ("GET", "/api/albums"):
            return JSONResponse([self._album_json(a) for a in self.albums.values()])
        if (method, path) == ("POST", "/api/albums"):
            body = await request.json()
            return JSONResponse(
                self._album_json(self.albums[self.add_album(body["albumName"])]), status_code=201
            )
        if (method, path) == ("POST", "/api/assets/bulk-upload-check"):
            body = await request.json()
            results = []
            for item in body["assets"]:
                found = self.assets.get(item["checksum"])
                if found is None:
                    results.append({"id": item["id"], "action": "accept"})
                else:
                    results.append(
                        {
                            "id": item["id"],
                            "action": "reject",
                            "reason": "duplicate",
                            "assetId": found.id,
                            "isTrashed": found.trashed,
                        }
                    )
            return JSONResponse({"results": results})
        if (method, path) == ("POST", "/api/assets"):
            return await self._upload(request)
        if method == "PATCH" and path.startswith("/api/assets/"):
            if self.fail_description is not None:
                return JSONResponse({"message": "nope"}, status_code=self.fail_description)
            asset_id = path.removeprefix("/api/assets/")
            found = next((a for a in self.assets.values() if a.id == asset_id), None)
            if found is None:
                return JSONResponse({"message": "Not found"}, status_code=400)
            found.description = (await request.json())["description"]
            return JSONResponse({"id": found.id, "exifInfo": {"description": found.description}})
        if method == "PUT" and path.startswith("/api/albums/") and path.endswith("/assets"):
            album = self.albums.get(path.split("/")[3])
            if album is None:
                return JSONResponse({"message": "Album not found"}, status_code=400)
            if album.users.get(ME) not in ("owner", "editor"):
                msg = "Not found or no albumAsset.create access"
                return JSONResponse({"message": msg}, status_code=400)
            known = {a.id for a in self.assets.values()}
            out = []
            for asset_id in (await request.json())["ids"]:
                if asset_id not in known:
                    out.append({"id": asset_id, "success": False, "error": "not_found"})
                elif asset_id in album.assets:
                    out.append({"id": asset_id, "success": False, "error": "duplicate"})
                else:
                    album.assets.append(asset_id)
                    out.append({"id": asset_id, "success": True})
            return JSONResponse(out)
        return JSONResponse({"message": "not found"}, status_code=404)

    async def _upload(self, request: Request) -> Response:
        form = await request.form()
        fields = {k: v for k, v in form.items() if not isinstance(v, UploadFile)}
        upload = form["assetData"]
        assert isinstance(upload, UploadFile)
        data = await upload.read()
        self.uploads.append({**fields, "size": len(data)})
        sha = hashlib.sha1(data, usedforsecurity=False).hexdigest()
        if sha in self.assets:
            return JSONResponse({"id": self.assets[sha].id, "status": "duplicate"})
        a = FakeAsset(
            str(uuid.uuid4()),
            sha,
            str(fields.get("filename")),
            str(fields["fileCreatedAt"]),
            str(fields["fileModifiedAt"]),
        )
        self.assets[sha] = a
        return JSONResponse({"id": a.id, "status": "created"}, status_code=201)

    def app(self) -> Starlette:
        methods = ["GET", "POST", "PUT", "PATCH", "DELETE"]
        return Starlette(routes=[Route("/{path:path}", self._handle, methods=methods)])


@asynccontextmanager
async def running_immich() -> AsyncGenerator[FakeImmich]:
    fake = FakeImmich()
    async with serving(fake.app()) as url:
        fake.url = url
        yield fake
