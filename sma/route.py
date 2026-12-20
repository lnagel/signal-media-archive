"""``route()``: the pure decision of what to do with one received envelope.

No I/O. The caller looks groups up, enqueues ``Route.jobs`` in one
transaction, then deletes ``Route.drop`` and runs ``groups.sync()`` if asked.
"""

from collections.abc import Callable, Mapping
from dataclasses import dataclass, field
from typing import Any

from sma.store import Group, GroupState, NewJob

# Photos and videos sent as media. Only image/jpeg and video/mp4 are observed so
# far; extend deliberately (spec "Open points").
ALLOWED_CONTENT_TYPES = frozenset(
    {
        "image/jpeg",
        "image/png",
        "image/webp",
        "image/heic",
        "image/heif",
        "video/mp4",
        "video/quicktime",
    }
)

GroupLookup = Callable[[str], Group | None]
"""Known group by envelope ``groupInfo.groupId`` (the REST ``internal_id``)."""


@dataclass(frozen=True, slots=True)
class Route:
    jobs: list[NewJob] = field(default_factory=list)
    drop: list[str] = field(default_factory=list)  # attachment ids to DELETE after commit
    sync: bool = False  # call groups.sync()


IGNORE = Route()


def _eligible(att: Mapping[str, Any], view_once: bool) -> bool:
    return (
        att.get("contentType") in ALLOWED_CONTENT_TYPES
        and att.get("filename") is None
        and not att.get("isVoiceNote")
        and not view_once
    )


def description(envelope: Mapping[str, Any], msg: Mapping[str, Any], sender: str) -> str:
    """The Immich asset description: the message text (if any), then the sender's name.

    The name is ``sourceName``, or the sender's ACI when that is missing.
    """
    text = msg.get("message")
    text = text.strip() if isinstance(text, str) else ""
    name = envelope.get("sourceName")
    name = name.strip() if isinstance(name, str) else ""
    return f"{text}\n{name or sender}" if text else name or sender


def route(envelope: Any, lookup: GroupLookup) -> Route:
    """Decide what one envelope (the ``envelope`` object of a WS frame) means.

    - Only ``dataMessage`` counts; typing, receipts, sync messages and
      ``editMessage`` envelopes are ignored, as are ``remoteDelete`` messages
      (archived photos stay).
    - ``groupInfo.type == "UPDATE"`` asks for a sync.
    - Direct messages, unknown groups and non-``active`` groups drop all
      attachments; an unknown group also asks for a sync.
    - In an ``active`` group, allowlisted attachments become jobs (album
      resolved now, with the asset ``description``); the rest are dropped.
    """
    if not isinstance(envelope, Mapping):
        return IGNORE
    msg = envelope.get("dataMessage")
    if not isinstance(msg, Mapping) or msg.get("remoteDelete") is not None:
        return IGNORE

    raw = msg.get("attachments")
    attachments = [
        a for a in (raw if isinstance(raw, list) else []) if isinstance(a, Mapping) and a.get("id")
    ]
    all_ids = [str(a["id"]) for a in attachments]

    info = msg.get("groupInfo")
    if not isinstance(info, Mapping) or not info.get("groupId"):
        return Route(drop=all_ids)  # direct message

    update = info.get("type") == "UPDATE"
    group = lookup(str(info["groupId"]))
    if group is None:
        return Route(drop=all_ids, sync=True)
    if group.state is not GroupState.ACTIVE or group.album_id is None:
        return Route(drop=all_ids, sync=update)

    sender = envelope.get("sourceUuid")
    ts = msg.get("timestamp")
    if not isinstance(sender, str) or not sender or not isinstance(ts, int):
        return Route(drop=all_ids, sync=update)

    view_once = msg.get("viewOnce") is True
    desc = description(envelope, msg, sender)
    jobs: list[NewJob] = []
    drop: list[str] = []
    for a in attachments:
        if _eligible(a, view_once):
            jobs.append(
                NewJob(str(a["id"]), group.id, group.album_id, sender, ts, a["contentType"], desc)
            )
        else:
            drop.append(str(a["id"]))
    return Route(jobs=jobs, drop=drop, sync=update)
