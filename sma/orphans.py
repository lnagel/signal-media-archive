"""Orphaned attachments: stored in signal-api but needed by no unfinished job.

An attachment is an orphan iff no ``pending`` or ``held`` job references it.
They come from a hard kill between signal-api storing an attachment and the
receiver's commit, a failed delete, or a reused attachment id (Signal re-sends
and forwards media under the same id) whose jobs are all finished. They're
listed on the Activity page, deletable there, and deleted at startup once older
than 7 days. They are never uploaded. signal-api gives no timestamps, so the
age counts from when SMA first saw the orphan (``orphans`` table).
"""

import logging

from sma.signal_client import SignalClient
from sma.store import Orphan, Store, now_ms

log = logging.getLogger(__name__)

MAX_AGE_MS = 7 * 24 * 3600 * 1000


async def list_orphans(signal: SignalClient, store: Store) -> list[Orphan]:
    """``GET /v1/attachments`` minus every unfinished job's attachment, oldest first."""
    return store.observe_orphans(await signal.attachments())


async def delete_orphan(signal: SignalClient, store: Store, attachment_id: str) -> bool:
    """Admin delete. Refuses (returns False) if an unfinished job references it by now."""
    if store.has_unfinished_job(attachment_id):
        return False
    await signal.delete_attachment(attachment_id)
    store.forget_orphan(attachment_id)
    return True


async def cleanup(
    signal: SignalClient, store: Store, *, max_age_ms: int = MAX_AGE_MS, now: int | None = None
) -> list[str]:
    """Startup: delete orphans first seen more than ``max_age_ms`` ago. Returns their ids."""
    t = now_ms() if now is None else now
    deleted: list[str] = []
    for o in await list_orphans(signal, store):
        if t - o.first_seen_at > max_age_ms and await delete_orphan(signal, store, o.attachment_id):
            deleted.append(o.attachment_id)
    if deleted:
        log.info("orphans: deleted %d older than 7 days", len(deleted))
    return deleted
