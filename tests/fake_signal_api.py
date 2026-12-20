"""A tiny in-process fake of signal-cli-rest-api for tests (never the real one)."""

import asyncio
import json
import socket
from collections.abc import AsyncGenerator, Callable
from contextlib import asynccontextmanager
from dataclasses import dataclass, field
from typing import Any
from urllib.parse import unquote

import uvicorn
from starlette.applications import Starlette
from starlette.requests import Request
from starlette.responses import JSONResponse, Response
from starlette.routing import Route, WebSocketRoute
from starlette.websockets import WebSocket, WebSocketDisconnect

CLOSE = object()  # put on ``frames`` to make the server drop the connection


@dataclass
class FakeSignalApi:
    frames: asyncio.Queue[Any] = field(default_factory=asyncio.Queue)
    connections: list[str] = field(default_factory=list)  # ACI path segment per connect
    connected: asyncio.Event = field(default_factory=asyncio.Event)
    requests: list[tuple[str, str, Any]] = field(default_factory=list)  # method, path, json
    fail_delete: set[str] = field(default_factory=set)
    # Optional state; None keeps the fixed default responses below.
    blobs: dict[str, bytes] | None = None  # stored attachments by id
    groups: list[dict[str, Any]] | None = None  # GET /v1/groups body
    accounts: list[dict[str, Any]] | None = None  # GET /v1/accounts body
    fail_status: dict[str, int] = field(default_factory=dict)  # path -> status for any method
    url: str = ""

    def send(self, frame: Any) -> None:
        """Queue a frame: dict -> JSON text, str/bytes as is, CLOSE drops the connection."""
        self.frames.put_nowait(json.dumps(frame) if isinstance(frame, dict) else frame)

    @property
    def deleted(self) -> list[str]:
        return [p.rsplit("/", 1)[1] for m, p, _ in self.requests if m == "DELETE"]

    @property
    def receipts(self) -> list[tuple[str, int]]:
        return [
            (b["recipient"], b["timestamp"])
            for m, p, b in self.requests
            if m == "POST" and p.startswith("/v1/receipts/")
        ]

    def calls(self, method: str, prefix: str) -> list[str]:
        return [p for m, p, _ in self.requests if m == method and p.startswith(prefix)]

    def _stateful(self, method: str, path: str) -> Response | None:
        if (status := self.fail_status.get(path)) is not None:
            return Response(status_code=status)
        if method == "GET" and path == "/v1/accounts" and self.accounts is not None:
            return JSONResponse(self.accounts)
        if path.startswith("/v1/groups/") and self.groups is not None:
            if method == "GET":
                return JSONResponse(self.groups)
            # POST .../{id}/join or .../{id}/quit: membership follows, like signal-api
            *_, group_id, action = unquote(path).split("/")
            for g in self.groups:
                if g["id"] == group_id:
                    g["member"] = action == "join"
            return Response(status_code=204)
        if self.blobs is None or not path.startswith("/v1/attachments"):
            return None
        if method == "GET" and path == "/v1/attachments":
            return JSONResponse(sorted(self.blobs))
        attachment_id = path.rsplit("/", 1)[1]
        if attachment_id not in self.blobs:
            return Response(status_code=404)
        if method == "DELETE":
            del self.blobs[attachment_id]
            return Response(status_code=204)
        return Response(self.blobs[attachment_id], media_type="application/octet-stream")

    async def _ws(self, ws: WebSocket) -> None:
        await ws.accept()
        self.connections.append(ws.path_params["aci"])
        self.connected.set()
        try:
            while True:
                frame = await self.frames.get()
                if frame is CLOSE:
                    await ws.close()
                    return
                if isinstance(frame, bytes):
                    await ws.send_bytes(frame)
                else:
                    await ws.send_text(frame)
        except WebSocketDisconnect:
            return

    async def _http(self, request: Request) -> Response:
        body = await request.body()
        payload: Any = json.loads(body) if body else {}
        self.requests.append((request.method, request.url.path, payload))
        path = request.url.path
        if (stateful := self._stateful(request.method, path)) is not None:
            return stateful
        if request.method == "DELETE" and path.rsplit("/", 1)[1] in self.fail_delete:
            return Response(status_code=500)
        if request.method == "GET" and path == "/v1/accounts":
            return JSONResponse([{"number": "", "aci": "0a1b2c3d-4e5f-6071-8293-a4b5c6d7e8f9"}])
        if request.method == "GET" and path.startswith("/v1/groups/"):
            return JSONResponse(
                [
                    {
                        "id": "group.YWJj",
                        "internal_id": "abc",
                        "name": "Family",
                        "members": ["x", "y"],
                        "member": True,
                    }
                ]
            )
        if request.method == "GET" and path == "/v1/attachments":
            return JSONResponse(["a1", "a2"])
        if request.method == "GET" and path.startswith("/v1/attachments/"):
            if path.endswith("/gone"):
                return Response(status_code=404)
            return Response(b"\xff\xd8bytes", media_type="application/octet-stream")
        if request.method == "POST" and path.endswith("/username"):
            return JSONResponse(
                {"username": payload["username"], "username_link": "https://signal.me/#eu/x"},
                status_code=201,
            )
        if request.method == "DELETE" and path.endswith("/gone"):
            return Response(status_code=404)
        return Response(status_code=204)

    def app(self) -> Starlette:
        methods = ["GET", "POST", "PUT", "DELETE"]
        return Starlette(
            routes=[
                WebSocketRoute("/v1/receive/{aci}", self._ws),
                Route("/{path:path}", self._http, methods=methods),
            ]
        )


@asynccontextmanager
async def serving(
    app: Starlette, on_exit: Callable[[], None] = lambda: None
) -> AsyncGenerator[str]:
    """Serve ``app`` on a free local port; yields its base URL."""
    sock = socket.socket()
    sock.bind(("127.0.0.1", 0))
    port = sock.getsockname()[1]
    config = uvicorn.Config(app, lifespan="off", ws="wsproto", log_level="warning")
    server = uvicorn.Server(config)
    task = asyncio.create_task(server.serve(sockets=[sock]))
    while not server.started:  # noqa: ASYNC110 - uvicorn exposes only a flag
        await asyncio.sleep(0.01)
    try:
        yield f"http://127.0.0.1:{port}"
    finally:
        server.should_exit = True
        on_exit()
        await asyncio.wait_for(task, 10)
        sock.close()


@asynccontextmanager
async def running_fake() -> AsyncGenerator[FakeSignalApi]:
    fake = FakeSignalApi()
    # on exit, CLOSE releases a blocked WS handler
    async with serving(fake.app(), on_exit=lambda: fake.send(CLOSE)) as url:
        fake.url = url
        yield fake
