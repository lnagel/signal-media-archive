"""Receiver task: the one WebSocket subscriber (I9) turning envelopes into jobs.

Per envelope: record its arrival, ``route()`` it, enqueue its jobs in one short
transaction (I2), and only after the commit delete dropped attachments, run
``groups.sync()`` if asked and wake the uploader. Never crashes on a bad frame.

While signal-api is down, the first failed connect is a WARNING and repeats of
the same failure are DEBUG; ``receive: connected`` says when it is back.
"""

import asyncio
import contextlib
import json
import logging
from collections.abc import Awaitable, Callable

from httpx2.websockets import AsyncWebSocketSession, WebSocketInvalidTypeReceived

from sma import trace
from sma.route import route
from sma.signal_client import SignalClient, log_failure, unreachable
from sma.store import Store

log = logging.getLogger(__name__)

BACKOFF_INITIAL_S = 1.0
BACKOFF_MAX_S = 60.0

GroupsSync = Callable[[], Awaitable[None]]
"""``groups.sync()``: fetch ``GET /v1/groups`` and upsert."""


class Receiver:
    def __init__(
        self,
        signal: SignalClient,
        store: Store,
        aci: str,
        *,
        sync_groups: GroupsSync,
        wake_uploader: Callable[[], None],
        backoff_initial_s: float = BACKOFF_INITIAL_S,
        backoff_max_s: float = BACKOFF_MAX_S,
        sync_on_connect: bool = False,
    ) -> None:
        self._signal = signal
        self._store = store
        self._aci = aci
        self._sync_groups = sync_groups
        self._wake_uploader = wake_uploader
        self._backoff_initial_s = backoff_initial_s
        self._backoff_max_s = backoff_max_s
        # The startup groups.sync() failed: sync once connected (until it succeeds).
        self._sync_on_connect = sync_on_connect
        self._stopping = asyncio.Event()

    def stop(self) -> None:
        """SIGTERM: stop receiving; the envelope in hand is finished, then ``run`` returns."""
        self._stopping.set()

    async def run(self) -> None:
        """Receive until ``stop()``, reconnecting with capped exponential backoff."""
        delay = self._backoff_initial_s
        failures = 0  # consecutive, since the last successful connect
        last = ""  # the last failure logged, to log its repeats at DEBUG only
        while not self._stopping.is_set():
            try:
                async with self._signal.receive(self._aci) as ws:
                    if failures:
                        log.info("receive: connected after %d failed attempt(s)", failures)
                    else:
                        log.info("receive: connected")
                    failures, last = 0, ""
                    if self._sync_on_connect:
                        self._sync_on_connect = not await self._sync("receive: groups.sync()")
                    while (text := await self._next_text(ws)) is not None:
                        delay = self._backoff_initial_s
                        await self.handle_frame(text)
            except Exception as e:
                if not self._stopping.is_set():
                    failures += 1
                    what = (
                        f"signal-api not reachable ({type(e).__name__})"
                        if unreachable(e)
                        else f"connection lost ({e!r})"
                    )
                    level = logging.DEBUG if what == last else logging.WARNING
                    log.log(level, "receive: %s; retrying in %.0f s", what, delay)
                    last = what
            if self._stopping.is_set():
                break
            with contextlib.suppress(TimeoutError):
                await asyncio.wait_for(self._stopping.wait(), delay)
            delay = min(delay * 2, self._backoff_max_s)
        log.info("receive: stopped")

    async def _next_text(self, ws: AsyncWebSocketSession) -> str | None:
        """The next text frame, or None once stopping. Binary frames are skipped."""
        while True:
            recv = asyncio.ensure_future(ws.receive_text())
            stop = asyncio.ensure_future(self._stopping.wait())
            try:
                await asyncio.wait({recv, stop}, return_when=asyncio.FIRST_COMPLETED)
            finally:  # also on cancellation of run()
                stop.cancel()
                received = recv.done()
                if not received:
                    recv.cancel()
            if not received:  # stopping, nothing received: stop receiving
                await asyncio.gather(recv, return_exceptions=True)
                return None
            try:
                return recv.result()  # a frame already taken is always handled
            except WebSocketInvalidTypeReceived:
                log.warning("receive: ignoring non-text frame")

    async def handle_frame(self, text: str) -> None:
        """Process one WS frame. Logs and returns on anything unexpected."""
        try:
            frame = json.loads(text)
        except ValueError:
            trace.envelope({"raw": text})
            log.warning("receive: ignoring non-JSON frame (%d chars)", len(text))
            return
        trace.envelope(frame)
        envelope = frame.get("envelope") if isinstance(frame, dict) else None
        if not isinstance(envelope, dict):
            log.warning("receive: ignoring frame without envelope")
            return

        self._store.record_envelope()
        try:
            decision = route(envelope, self._store.group_by_internal_id)
        except Exception:
            log.exception("receive: route() failed, envelope ignored")
            return
        log.debug(
            "route: %d job(s) %s; dropped %s; sync %s; %s",
            len(decision.jobs),
            [j.attachment_id for j in decision.jobs],
            decision.drop_why or "none",
            "yes" if decision.sync else "no",
            decision.why or "-",
        )
        # No await between route() and the commit: the album is resolved "now".
        if decision.jobs:
            added = self._store.enqueue(decision.jobs)
            log.debug("receive: enqueued %d of %d job(s)", added, len(decision.jobs))
            if added:
                self._wake_uploader()

        for attachment_id in decision.drop:
            # Replayed envelope, or a reused attachment id (re-sent or forwarded
            # media): an unfinished job still needs the stored file.
            if self._store.has_unfinished_job(attachment_id):
                log.debug(
                    "receive: dropped attachment %s kept for an unfinished job", attachment_id
                )
                continue
            try:
                await self._signal.delete_attachment(attachment_id)
                log.debug("receive: dropped attachment %s deleted", attachment_id)
            except Exception as e:
                log.warning("receive: deleting attachment %s failed: %r", attachment_id, e)

        if decision.sync:
            log.debug("receive: running groups.sync()")
            await self._sync("receive: groups.sync()")

    async def _sync(self, what: str) -> bool:
        """``groups.sync()``; a failure is logged. True if it succeeded."""
        try:
            await self._sync_groups()
        except Exception as e:
            log_failure(log, what, e)
            return False
        return True
