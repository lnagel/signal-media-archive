"""Thin async client for signal-cli-rest-api (json-rpc mode).

Exactly the calls in the spec's "Calls used by sma" table, nothing else.
Every ``{number}`` path takes the bot's ACI as a dashed UUID (normalised here).
HTTP errors raise ``httpx2.HTTPStatusError`` unless a method documents otherwise.
"""

import base64
import logging
from collections.abc import AsyncGenerator
from contextlib import asynccontextmanager
from dataclasses import dataclass
from typing import Any
from urllib.parse import quote

import httpx2
from httpx2.websockets import AsyncWebSocketSession

from sma.aci import normalize_aci
from sma.store import ObservedGroup

MAX_WS_MESSAGE_BYTES = 1 << 20
TIMEOUT = httpx2.Timeout(60.0, connect=5.0)


def unreachable(e: BaseException) -> bool:
    """signal-api not answering at transport level (e.g. still starting): no traceback needed."""
    return isinstance(e, httpx2.TransportError)


def log_failure(logger: logging.Logger, what: str, e: Exception) -> None:
    """``what`` failed: one WARNING line if signal-api isn't reachable, else with traceback."""
    if unreachable(e):
        logger.warning("%s skipped: signal-api not reachable (%s)", what, type(e).__name__)
    else:
        logger.error("%s failed", what, exc_info=e)


def rest_group_id(internal_id: str) -> str:
    """REST group id for an envelope's ``groupInfo.groupId`` (= ``internal_id``)."""
    return "group." + base64.b64encode(internal_id.encode()).decode()


@dataclass(frozen=True, slots=True)
class Account:
    number: str  # "" for a number-less account
    aci: str


@dataclass(frozen=True, slots=True)
class UsernameResult:
    username: str
    username_link: str


def _seg(value: str) -> str:
    return quote(value, safe="")


class SignalClient:
    def __init__(self, base_url: str, *, transport: httpx2.AsyncBaseTransport | None = None):
        # trust_env=False: signal-api is on an internal network, never via a proxy.
        self._http = httpx2.AsyncClient(
            base_url=base_url.rstrip("/"), timeout=TIMEOUT, trust_env=False, transport=transport
        )

    async def aclose(self) -> None:
        await self._http.aclose()

    # -- account ----------------------------------------------------------

    async def accounts(self) -> list[Account]:
        """``GET /v1/accounts``."""
        r = await self._http.get("/v1/accounts")
        r.raise_for_status()
        return [Account(a.get("number") or "", a.get("aci") or "") for a in r.json()]

    async def set_profile_name(self, aci: str, name: str) -> None:
        """``PUT /v1/profiles/{aci}``."""
        r = await self._http.put(f"/v1/profiles/{normalize_aci(aci)}", json={"name": name})
        r.raise_for_status()

    async def set_username(self, aci: str, username: str) -> UsernameResult:
        """``POST /v1/accounts/{aci}/username``; (re-)claims it and returns the link."""
        r = await self._http.post(
            f"/v1/accounts/{normalize_aci(aci)}/username", json={"username": username}
        )
        r.raise_for_status()
        body = r.json()
        return UsernameResult(body["username"], body["username_link"])

    # -- receive ----------------------------------------------------------

    @asynccontextmanager
    async def receive(self, aci: str) -> AsyncGenerator[AsyncWebSocketSession]:
        """``ws /v1/receive/{aci}``. Exactly one subscriber may exist (I9)."""
        async with self._http.websocket(
            f"/v1/receive/{normalize_aci(aci)}", max_message_size_bytes=MAX_WS_MESSAGE_BYTES
        ) as ws:
            yield ws

    # -- groups -----------------------------------------------------------

    async def groups(self, aci: str) -> list[ObservedGroup]:
        """``GET /v1/groups/{aci}``."""
        r = await self._http.get(f"/v1/groups/{normalize_aci(aci)}")
        r.raise_for_status()
        return [
            ObservedGroup(
                id=g["id"],
                internal_id=g["internal_id"],
                name=g.get("name") or "",
                member_count=len(g.get("members") or []),
                member=bool(g.get("member")),
            )
            for g in r.json()
        ]

    async def join_group(self, aci: str, group_id: str) -> None:
        """``POST /v1/groups/{aci}/{id}/join``."""
        r = await self._http.post(f"/v1/groups/{normalize_aci(aci)}/{_seg(group_id)}/join")
        r.raise_for_status()

    async def quit_group(self, aci: str, group_id: str) -> None:
        """``POST /v1/groups/{aci}/{id}/quit``."""
        r = await self._http.post(f"/v1/groups/{normalize_aci(aci)}/{_seg(group_id)}/quit")
        r.raise_for_status()

    # -- attachments ------------------------------------------------------

    async def attachments(self) -> list[str]:
        """``GET /v1/attachments``: ids of all stored attachments."""
        r = await self._http.get("/v1/attachments")
        r.raise_for_status()
        return [str(a) for a in r.json() or []]

    async def get_attachment(self, attachment_id: str) -> bytes | None:
        """``GET /v1/attachments/{id}``. None on 404 (already deleted)."""
        r = await self._http.get(f"/v1/attachments/{_seg(attachment_id)}")
        if r.status_code == 404:
            return None
        r.raise_for_status()
        return r.content

    async def delete_attachment(self, attachment_id: str) -> None:
        """``DELETE /v1/attachments/{id}``. A 404 (already gone) counts as success."""
        r = await self._http.delete(f"/v1/attachments/{_seg(attachment_id)}")
        if r.status_code != 404:
            r.raise_for_status()

    # -- receipts ---------------------------------------------------------

    async def send_read_receipt(self, aci: str, recipient: str, timestamp: int) -> None:
        """``POST /v1/receipts/{aci}``: the bot's only outgoing message (I10)."""
        body: dict[str, Any] = {
            "receipt_type": "read",
            "recipient": recipient,
            "timestamp": timestamp,
        }
        r = await self._http.post(f"/v1/receipts/{normalize_aci(aci)}", json=body)
        r.raise_for_status()
