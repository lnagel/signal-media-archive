"""A tiny in-process fake of signal-cli-rest-api for tests (never the real one)."""

import asyncio
import json
import socket
from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager
from dataclasses import dataclass, field
from typing import Any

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
    url: str = ""

    def send(self, frame: Any) -> None:
        """Queue a frame: dict -> JSON text, str/bytes as is, CLOSE drops the connection."""
        self.frames.put_nowait(json.dumps(frame) if isinstance(frame, dict) else frame)

    @property
    def deleted(self) -> list[str]:
        return [p.rsplit("/", 1)[1] for m, p, _ in self.requests if m == "DELETE"]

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
async def running_fake() -> AsyncGenerator[FakeSignalApi]:
    fake = FakeSignalApi()
    sock = socket.socket()
    sock.bind(("127.0.0.1", 0))
    port = sock.getsockname()[1]
    config = uvicorn.Config(fake.app(), lifespan="off", ws="wsproto", log_level="warning")
    server = uvicorn.Server(config)
    task = asyncio.create_task(server.serve(sockets=[sock]))
    while not server.started:  # noqa: ASYNC110 - uvicorn exposes only a flag
        await asyncio.sleep(0.01)
    fake.url = f"http://127.0.0.1:{port}"
    try:
        yield fake
    finally:
        server.should_exit = True
        fake.send(CLOSE)  # release a blocked WS handler
        await asyncio.wait_for(task, 10)
        sock.close()
