from typing import Any

import pytest

from sma.route import ALLOWED_CONTENT_TYPES, IGNORE, Route, route
from sma.signal_client import rest_group_id
from sma.store import Group, GroupState, NewJob

INTERNAL = "4UNGabc+/LUk="
REST_ID = rest_group_id(INTERNAL)
SENDER = "0a1b2c3d-4e5f-6071-8293-a4b5c6d7e8f9"
TS = 1766220000123
ALBUM = "album-1"


def group(state: GroupState = GroupState.ACTIVE, album: str | None = ALBUM) -> Group:
    return Group(
        id=REST_ID,
        internal_id=INTERNAL,
        name="Family",
        member_count=4,
        state=state,
        album_id=album,
        previous_album_id=None,
        album_unavailable=False,
        first_seen_at=1,
        last_upload_at=None,
    )


def lookup_for(*groups: Group):
    known = {g.internal_id: g for g in groups}
    return known.get


ACTIVE = lookup_for(group())
NOBODY = lookup_for()


def att(
    id: str = "att1",
    content_type: str = "image/jpeg",
    filename: str | None = None,
    voice: bool = False,
) -> dict[str, Any]:
    return {
        "id": id,
        "contentType": content_type,
        "filename": filename,
        "size": 1234,
        "width": 800,
        "height": 600,
        "caption": None,
        "isVoiceNote": voice,
        "uploadTimestamp": TS + 5,
    }


def envelope(
    *attachments: dict[str, Any],
    group_id: str | None = INTERNAL,
    gtype: str = "DELIVER",
    **msg: Any,
) -> dict[str, Any]:
    data: dict[str, Any] = {
        "timestamp": TS,
        "message": None,
        "expiresInSeconds": 0,
        "viewOnce": False,
        "hasProfileKey": True,
        "isEndSession": False,
        "isExpirationUpdate": False,
        "isProfileKeyUpdate": False,
        "attachments": list(attachments),
    }
    if group_id is not None:
        data["groupInfo"] = {
            "groupId": group_id,
            "groupName": "Family",
            "revision": 3,
            "type": gtype,
        }
    data.update(msg)
    return {
        "source": SENDER,
        "sourceUuid": SENDER,
        "sourceNumber": None,
        "sourceName": "Alice",
        "sourceDevice": 1,
        "timestamp": TS,
        "serverReceivedTimestamp": TS + 10,
        "serverDeliveredTimestamp": TS + 20,
        "dataMessage": data,
    }


def job(id: str = "att1", content_type: str = "image/jpeg") -> NewJob:
    return NewJob(id, REST_ID, ALBUM, SENDER, TS, content_type, "Alice")


# -- allowlist ------------------------------------------------------------------


@pytest.mark.parametrize("content_type", sorted(ALLOWED_CONTENT_TYPES))
def test_allowlisted_types_become_jobs(content_type: str) -> None:
    r = route(envelope(att(content_type=content_type)), ACTIVE)
    assert r == Route(jobs=[job(content_type=content_type)])


def test_observed_jpeg_and_mp4() -> None:
    r = route(envelope(att("a", "image/jpeg"), att("b", "video/mp4")), ACTIVE)
    assert r.jobs == [job("a", "image/jpeg"), job("b", "video/mp4")]
    assert r.drop == []
    assert r.sync is False


@pytest.mark.parametrize(
    "content_type",
    ["image/svg+xml", "audio/aac", "image/gif", "application/pdf", "text/x-signal-plain", ""],
)
def test_other_types_dropped(content_type: str) -> None:
    assert route(envelope(att(content_type=content_type)), ACTIVE) == Route(drop=["att1"])


def test_missing_content_type_dropped() -> None:
    a = att()
    del a["contentType"]
    assert route(envelope(a), ACTIVE) == Route(drop=["att1"])


@pytest.mark.parametrize(
    ("content_type", "filename"),
    [("image/jpeg", "IMG_0001.jpg"), ("image/svg+xml", "logo.svg"), ("image/gif", "a.gif")],
)
def test_sent_as_file_dropped(content_type: str, filename: str) -> None:
    r = route(envelope(att(content_type=content_type, filename=filename)), ACTIVE)
    assert r == Route(drop=["att1"])


def test_voice_note_dropped() -> None:
    assert route(envelope(att(content_type="audio/aac", voice=True)), ACTIVE) == Route(
        drop=["att1"]
    )
    # even with an allowlisted type
    assert route(envelope(att(voice=True)), ACTIVE) == Route(drop=["att1"])


def test_view_once_drops_everything() -> None:
    r = route(envelope(att("a"), att("b", "video/mp4"), viewOnce=True), ACTIVE)
    assert r == Route(drop=["a", "b"])


def test_mixed_message_photo_voice_file() -> None:
    r = route(
        envelope(
            att("photo"),
            att("voice", "audio/aac", voice=True),
            att("file", "image/svg+xml", filename="x.svg"),
        ),
        ACTIVE,
    )
    assert r == Route(jobs=[job("photo")], drop=["voice", "file"])


def test_multi_photo_message_is_one_message() -> None:
    r = route(envelope(att("a"), att("b"), att("c")), ACTIVE)
    assert [j.attachment_id for j in r.jobs] == ["a", "b", "c"]
    assert {(j.sender_aci, j.message_ts) for j in r.jobs} == {(SENDER, TS)}


def test_job_fields() -> None:
    (j,) = route(envelope(att()), ACTIVE).jobs
    assert j.group_id == REST_ID  # REST id, not internal id
    assert j.album_id == ALBUM  # resolved at routing time
    assert j.sender_aci == SENDER  # envelope.sourceUuid
    assert j.message_ts == TS  # dataMessage.timestamp


def test_uses_data_message_timestamp_and_source_uuid() -> None:
    e = envelope(att())
    e["timestamp"] = 1
    e["source"] = "+491700000000"
    (j,) = route(e, ACTIVE).jobs
    assert j.message_ts == TS
    assert j.sender_aci == SENDER


def test_text_only_message_does_nothing() -> None:
    assert route(envelope(message="hello"), ACTIVE) == IGNORE


# -- groups -----------------------------------------------------------------------


def test_direct_message_dropped() -> None:
    assert route(envelope(att(), group_id=None), ACTIVE) == Route(drop=["att1"])


def test_unknown_group_syncs_and_drops() -> None:
    assert route(envelope(att("a"), att("b")), NOBODY) == Route(drop=["a", "b"], sync=True)


def test_unknown_group_text_only_still_syncs() -> None:
    assert route(envelope(), NOBODY) == Route(sync=True)


@pytest.mark.parametrize(
    "state",
    [GroupState.PAUSED, GroupState.NEEDS_REVIEW, GroupState.LEFT, GroupState.INVITED],
)
def test_non_active_group_drops(state: GroupState) -> None:
    lookup = lookup_for(group(state, album=ALBUM if state is GroupState.PAUSED else None))
    assert route(envelope(att("a"), att("b")), lookup) == Route(drop=["a", "b"])


def test_active_without_album_drops() -> None:
    assert route(envelope(att()), lookup_for(group(album=None))) == Route(drop=["att1"])


def test_lookup_by_internal_id() -> None:
    seen: list[str] = []

    def lookup(internal_id: str) -> Group | None:
        seen.append(internal_id)
        return group()

    route(envelope(att()), lookup)
    assert seen == [INTERNAL]


@pytest.mark.parametrize(
    "lookup",
    [ACTIVE, NOBODY, lookup_for(group(GroupState.PAUSED))],
    ids=["active", "unknown", "paused"],
)
def test_update_envelope_syncs(lookup: Any) -> None:
    r = route(envelope(gtype="UPDATE"), lookup)
    assert r.sync is True
    assert r.jobs == []
    assert r.drop == []


# -- envelopes that are not media messages ----------------------------------------


def base() -> dict[str, Any]:
    e = envelope()
    del e["dataMessage"]
    return e


def test_typing_ignored() -> None:
    e = base() | {"typingMessage": {"action": "STARTED", "timestamp": TS, "groupId": INTERNAL}}
    assert route(e, NOBODY) == IGNORE


def test_receipt_ignored() -> None:
    e = base() | {"receiptMessage": {"when": TS, "isDelivery": True, "timestamps": [TS]}}
    assert route(e, NOBODY) == IGNORE


def test_sync_message_ignored() -> None:
    e = base() | {"syncMessage": {"sentMessage": envelope(att())["dataMessage"]}}
    assert route(e, ACTIVE) == IGNORE


def test_remote_delete_ignored() -> None:
    # "delete for everyone": nothing enqueued, nothing deleted, archived photos stay
    e = envelope(remoteDelete={"timestamp": TS - 1000})
    assert route(e, ACTIVE) == IGNORE
    assert route(e, NOBODY) == IGNORE


def test_edit_message_ignored() -> None:
    edited = envelope(att("new"))["dataMessage"]
    e = base() | {"editMessage": {"targetSentTimestamp": TS - 1000, "dataMessage": edited}}
    assert route(e, ACTIVE) == IGNORE


@pytest.mark.parametrize("expires", [0, 30, 604800])
def test_disappearing_messages_archived(expires: int) -> None:
    r = route(envelope(att(), expiresInSeconds=expires), ACTIVE)
    assert r == Route(jobs=[job()])


@pytest.mark.parametrize(
    "bad",
    [
        None,
        "x",
        [],
        {},
        {"dataMessage": None},
        {"dataMessage": "x"},
        {"dataMessage": {"attachments": "x"}},
        {"dataMessage": {"groupInfo": "x", "attachments": [att()]}},
        {"dataMessage": {"attachments": [None, {"contentType": "image/jpeg"}]}},
    ],
)
def test_malformed_never_raises(bad: Any) -> None:
    r = route(bad, ACTIVE)
    assert r.jobs == []


def test_missing_sender_or_timestamp_drops() -> None:
    e = envelope(att())
    del e["sourceUuid"]
    assert route(e, ACTIVE) == Route(drop=["att1"])
    e = envelope(att(), timestamp=None)
    assert route(e, ACTIVE) == Route(drop=["att1"])


# -- description -------------------------------------------------------------------


@pytest.mark.parametrize(
    ("text", "name", "expected"),
    [
        ("Beach day!", "Alice", "Beach day!\nAlice"),
        ("  Beach day!\n\n ", "Alice", "Beach day!\nAlice"),
        ("line 1\nline 2", "Alice", "line 1\nline 2\nAlice"),
        (None, "Alice", "Alice"),
        ("", "Alice", "Alice"),
        ("   ", "Alice", "Alice"),
        ("Hi", None, f"Hi\n{SENDER}"),
        ("Hi", "", f"Hi\n{SENDER}"),
        (None, "  ", SENDER),
    ],
)
def test_description_is_text_then_sender(text: str | None, name: str | None, expected: str) -> None:
    env = envelope(att("a"), att("b"), message=text)
    env["sourceName"] = name
    r = route(env, ACTIVE)
    assert [j.description for j in r.jobs] == [expected, expected]


def test_description_without_source_name_key() -> None:
    env = envelope(att(), message="Hi")
    del env["sourceName"]
    (j,) = route(env, ACTIVE).jobs
    assert j.description == f"Hi\n{SENDER}"
