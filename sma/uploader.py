"""Uploader task: pending jobs, oldest first, into Immich; then the read receipt.

Per job (spec "Uploader"; every step is idempotent, I3):

1. ``GET /v1/attachments/{id}``. A 404 means a previous run finished only if
   that run recorded the album add (``album_added_at``): then ``done``.
   Otherwise the media never reached the album (attachment lost):
   ``failed``, and so no read receipt (I6, I10).
2. SHA-1, ``bulk-upload-check``: accept -> upload; duplicate -> reuse the
   asset; trashed -> ``trashed`` (final, never retried), delete the
   attachment (I6).
3. ``POST /api/assets``, then record that this job uploaded the asset.
   Description: ``PATCH /api/assets/{id}`` with the message text and sender,
   only for an asset this job uploaded itself (also when a replay after a crash
   finds it as a duplicate); a re-sent or forwarded photo reusing an existing
   asset keeps that asset's description. It never blocks archiving: a refusal
   (any 4xx but 408/429, including 401/403 for a key without ``asset.update``)
   is a warning kept in ``last_error`` and the job goes on.
4. ``PUT /api/albums/{album}/assets``; "duplicate" is success; 400 -> ``held``
   (attachment kept, group flagged "album unavailable").
5. Record the album add, then ``DELETE /v1/attachments/{id}`` (only now, I4),
   then ``done``. Signal reuses attachment ids for re-sent and forwarded media,
   so several jobs (messages) can share one stored attachment: it is deleted
   only when no other ``pending`` or ``held`` job still needs it, here and on
   the trashed path. The last of them deletes it; the others find a duplicate
   in step 2 and link the same asset.
6. When every job of the message is ``done``: read receipt, ``receipt_sent``.

Transient errors (network, 5xx, 401/403/408/429) back off via the store; other
errors mark the job ``failed`` (Activity page Retry -> ``Store.retry_job``).
No transaction is held across network I/O: store calls are synchronous and
happen between awaits. The loop waits on local work only: a wake-up from the
receiver or the web, or the next job backoff due time.

Read receipts owed after a failed send are retried only at startup and when
the uploader is woken (new work), never on a timer. A transient failure
(network, 5xx) leaves the receipt owed; any other HTTP error (4xx) is recorded
with ``Store.mark_receipt_failed`` and the receipt is not retried.
"""

import asyncio
import contextlib
import hashlib
import logging

import httpx2

from sma.immich_client import (
    AlbumUnavailable,
    CheckAction,
    ImmichClient,
    upload_filename,
)
from sma.signal_client import SignalClient
from sma.store import Job, Store, now_ms
from sma.trace import Private

log = logging.getLogger(__name__)

ATTACHMENT_GONE = "attachment no longer available in signal-api"
TRANSIENT_STATUS = frozenset({401, 403, 408, 429})


def is_transient(e: Exception) -> bool:
    """Worth retrying with backoff: network trouble, server errors, auth/rate limits."""
    if isinstance(e, httpx2.HTTPStatusError):
        code = e.response.status_code
        return code >= 500 or code in TRANSIENT_STATUS
    return isinstance(e, httpx2.TransportError)


def describe_error(e: Exception) -> str:
    """Short, log- and UI-safe description of an error (no response bodies)."""
    if isinstance(e, httpx2.HTTPStatusError):
        r = e.response
        return f"HTTP {r.status_code} from {r.request.method} {r.request.url.path}"
    return f"{type(e).__name__}: {e}"[:500]


class Uploader:
    def __init__(self, signal: SignalClient, immich: ImmichClient, store: Store, aci: str) -> None:
        self._signal = signal
        self._immich = immich
        self._store = store
        self._aci = aci
        self._wake = asyncio.Event()
        self._stopping = asyncio.Event()
        self._receipts_owed = False  # a receipt send failed transiently; retry on wake

    def wake(self) -> None:
        """New jobs were committed (receiver) or a job was retried (web)."""
        self._wake.set()

    def stop(self) -> None:
        """Finish the job in hand, then return from ``run``. Cancelling is safe too (I3)."""
        self._stopping.set()
        self._wake.set()

    async def run(self) -> None:
        log.info("uploader: started")
        await self.send_owed_receipts()
        while not self._stopping.is_set():
            woken = self._wake.is_set()
            self._wake.clear()  # before looking, so a wake-up during work isn't lost
            if woken and self._receipts_owed:
                await self.send_owed_receipts()
            job = self._store.next_pending_job()
            if job is not None:
                await self.process(job)
                continue
            with contextlib.suppress(TimeoutError):
                await asyncio.wait_for(self._wake.wait(), self._sleep_s())
        log.info("uploader: stopped")

    def _sleep_s(self) -> float | None:
        """Until the next job backoff is due; None (only a wake-up) when there is none."""
        due = self._store.next_attempt_due()
        return None if due is None else max(0.0, (due - now_ms()) / 1000)

    async def process(self, job: Job) -> None:
        """Run one job's steps; on error back off (transient) or mark it ``failed``."""
        try:
            await self._steps(job)
        except Exception as e:
            if is_transient(e):
                due = self._store.schedule_retry(job.id, describe_error(e))
                log.warning(
                    "job %d: %s; retry in %.0f s",
                    job.id,
                    describe_error(e),
                    (due - now_ms()) / 1000,
                )
            else:
                log.exception("job %d failed", job.id)
                self._store.mark_failed(job.id, describe_error(e))

    async def _steps(self, job: Job) -> None:
        log.debug("job %d: attachment %s, attempt %d", job.id, job.attachment_id, job.attempts + 1)
        data = await self._signal.get_attachment(job.attachment_id)
        log.debug(
            "job %d: GET attachment: %s",
            job.id,
            "404 gone" if data is None else f"ok, {len(data)} bytes",
        )
        if data is None:
            if job.album_added_at is None:  # never reached the album: not a success
                self._store.mark_failed(job.id, ATTACHMENT_GONE)
                log.warning("job %d failed: %s", job.id, ATTACHMENT_GONE)
                return
            # a previous run added it to the album and then deleted the attachment
            self._store.mark_done(job.id, job.asset_id)
            await self._receipt(job)
            return

        check = await self._immich.check(hashlib.sha1(data, usedforsecurity=False).hexdigest())
        log.debug("job %d: bulk-upload-check: %s %s", job.id, check.action, check.asset_id or "")
        if check.action is CheckAction.TRASHED:
            self._store.mark_trashed(job.id)  # first: a crash must never turn this into done
            log.info("job %d: earlier copy is in Immich trash", job.id)
            try:
                await self._release_attachment(job)
            except Exception as e:
                log.warning("job %d: deleting attachment failed: %s", job.id, describe_error(e))
            return
        if check.action is CheckAction.DUPLICATE and check.asset_id is not None:
            asset_id = check.asset_id
            ours = job.uploaded_at is not None  # a previous run of this job uploaded it
        else:
            filename = upload_filename(job.attachment_id, job.content_type)
            asset_id = await self._immich.upload(data, filename, job.message_ts)
            log.debug("job %d: upload ok: asset %s", job.id, asset_id)
            self._store.mark_uploaded(job.id, asset_id)  # first: a replay still describes it
            ours = True
        warning = await self._describe(job, asset_id) if ours else None
        if not ours:
            log.debug("job %d: description kept (asset not uploaded by this job)", job.id)

        try:
            await self._immich.add_to_album(job.album_id, asset_id)
            log.debug("job %d: album add ok: album %s", job.id, job.album_id)
        except AlbumUnavailable as e:
            log.warning("job %d held: album %s unavailable (%s)", job.id, job.album_id, e)
            self._store.mark_held(job.id, f"album unavailable: {e}", asset_id=asset_id)
            return

        self._store.mark_album_added(job.id, asset_id)  # before the DELETE: see step 1
        await self._release_attachment(job)
        self._store.mark_done(job.id, asset_id, warning=warning)
        log.info("job %d done: asset %s in album %s", job.id, asset_id, job.album_id)
        await self._receipt(job)

    async def _describe(self, job: Job, asset_id: str) -> str | None:
        """Set the asset's description. Returns a warning if Immich refused it for good.

        Network trouble, 5xx, 408 and 429 raise (the job backs off); any other
        HTTP error, 401/403 included, must not stall archiving.
        """
        if not job.description:
            log.debug("job %d: no description", job.id)
            return None
        try:
            await self._immich.set_description(asset_id, job.description)
            log.debug("job %d: description PATCH ok: %r", job.id, Private(job.description))
        except httpx2.HTTPStatusError as e:
            code = e.response.status_code
            if code >= 500 or code in (408, 429):
                raise
            warning = f"description not set: {describe_error(e)}"
            log.warning("job %d: %s", job.id, warning)
            return warning
        return None

    async def _release_attachment(self, job: Job) -> None:
        """Delete the job's attachment unless another unfinished job still needs it."""
        if self._store.has_unfinished_job(job.attachment_id, except_job=job.id):
            log.info("job %d: attachment kept for another job", job.id)
            return
        await self._signal.delete_attachment(job.attachment_id)
        log.debug("job %d: attachment %s deleted", job.id, job.attachment_id)

    async def _receipt(self, job: Job) -> None:
        if self._store.message_needs_receipt(job.sender_aci, job.message_ts):
            await self._send_receipt(job.sender_aci, job.message_ts)
        else:
            log.debug("job %d: no receipt yet (other jobs of the message unfinished)", job.id)

    async def send_owed_receipts(self) -> None:
        """Send every receipt still owed (at startup, and on wake after a failed send).

        Stops at the first transient failure: signal-api is likely down, and
        the rest stay owed for the next wake-up.
        """
        self._receipts_owed = False
        for sender, ts in self._store.messages_needing_receipt():
            if not await self._send_receipt(sender, ts):
                return

    async def _send_receipt(self, sender: str, ts: int) -> bool:
        """Send one receipt. False if it failed transiently and is still owed."""
        try:
            await self._signal.send_read_receipt(self._aci, sender, ts)
        except httpx2.HTTPStatusError as e:
            if is_transient(e):
                return self._owe_receipt(sender, ts, e)
            log.error(
                "read receipt for %s/%d refused, not retried: %s", sender, ts, describe_error(e)
            )
            self._store.mark_receipt_failed(sender, ts, describe_error(e))
            return True
        except Exception as e:  # network trouble or anything unexpected: keep it owed
            return self._owe_receipt(sender, ts, e)
        self._store.mark_receipt_sent(sender, ts)
        log.debug("read receipt for %s/%d sent", sender, ts)
        return True

    def _owe_receipt(self, sender: str, ts: int, e: Exception) -> bool:
        log.warning(
            "read receipt for %s/%d failed, retried on next wake: %s", sender, ts, describe_error(e)
        )
        self._receipts_owed = True
        return False
