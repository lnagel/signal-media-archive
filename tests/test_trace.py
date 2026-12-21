"""SMA_TRACE: the debug trace file, its redaction and what never goes into it."""

import json
import logging
import re
import stat
from collections.abc import Iterator
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import pytest

from sma import trace
from sma.__main__ import main
from sma.config import Config, load
from sma.receiver import Receiver
from sma.route import route
from sma.signal_client import SignalClient
from sma.store import GroupState, JobState, NewJob, ObservedGroup, Setting, Store
from sma.trace import Private, TraceMode, redact
from sma.uploader import Uploader
from tests import test_route as rt
from tests.fake_immich import KEY, running_immich
from tests.fake_signal_api import running_fake
from tests.test_web import PASSWORD, Harness, rest_group

SALT = b"0123456789abcdef"
START = datetime(2026, 12, 21, 9, 14, 3, tzinfo=UTC)
NAME_RE = re.compile(r"sma-trace-\d{8}T\d{6}Z\.jsonl")


@pytest.fixture(autouse=True)
def _stop_trace() -> Iterator[None]:
    yield
    trace.stop()


def lines(path: Path) -> list[dict[str, Any]]:
    return [json.loads(line) for line in path.read_text().splitlines()]


def only_file(data_dir: Path) -> Path:
    (path,) = (data_dir / "trace").iterdir()
    return path


# -- config ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("value", "mode"),
    [("", None), ("  ", None), ("full", TraceMode.FULL), (" Redacted ", TraceMode.REDACTED)],
)
def test_config_values(value: str, mode: TraceMode | None) -> None:
    assert load({"SMA_TRACE": value}).trace is mode
    assert load({}).trace is None


@pytest.mark.parametrize("value", ["on", "true", "1", "debug", "fulll"])
def test_invalid_value_fails_fast(
    value: str, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    with pytest.raises(ValueError, match="SMA_TRACE"):
        load({"SMA_TRACE": value})
    monkeypatch.setenv("SMA_DATA_DIR", str(tmp_path))
    monkeypatch.setenv("SMA_TRACE", value)
    with pytest.raises(ValueError, match="SMA_TRACE"):
        main(["serve"])
    assert list(tmp_path.iterdir()) == []  # nothing started


# -- serve: off / on --------------------------------------------------------------------


async def fake_service(cfg: Config) -> int:
    logging.getLogger("sma.receiver").debug("a debug line")
    trace.envelope({"envelope": {"timestamp": 1}})
    return 0


def test_off_writes_nothing(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr("sma.__main__.run_service", fake_service)
    monkeypatch.setenv("SMA_DATA_DIR", str(tmp_path))
    monkeypatch.delenv("SMA_TRACE", raising=False)
    assert main(["serve"]) == 0
    assert not (tmp_path / "trace").exists()
    assert not logging.getLogger("sma").isEnabledFor(logging.DEBUG)


def test_on_writes_one_file_per_start(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr("sma.__main__.run_service", fake_service)
    monkeypatch.setenv("SMA_DATA_DIR", str(tmp_path))
    monkeypatch.setenv("SMA_TRACE", "full")
    assert main(["serve"]) == 0
    path = only_file(tmp_path)
    assert NAME_RE.fullmatch(path.name)
    assert stat.S_IMODE(path.stat().st_mode) == 0o600
    (started, *rest) = lines(path)
    assert started["msg"].startswith("trace: SMA_TRACE=full, debug trace in ")
    assert [(x["type"], x.get("msg"), x.get("data")) for x in rest] == [
        ("log", "a debug line", None),
        ("envelope", None, {"envelope": {"timestamp": 1}}),
    ]
    # after serve: back to INFO, nothing written any more
    assert not logging.getLogger("sma").isEnabledFor(logging.DEBUG)
    trace.envelope({"x": 1})
    assert len(lines(path)) == 3


def test_file_name_and_two_starts(tmp_path: Path) -> None:
    first = trace.start(TraceMode.FULL, tmp_path, now=START)
    assert first == tmp_path / "trace" / "sma-trace-20261221T091403Z.jsonl"
    trace.envelope({"n": 1})
    second = trace.start(TraceMode.FULL, tmp_path, now=START.replace(second=9))
    trace.envelope({"n": 2})
    trace.stop()
    assert sorted(p.name for p in (tmp_path / "trace").iterdir()) == [
        "sma-trace-20261221T091403Z.jsonl",
        "sma-trace-20261221T091409Z.jsonl",
    ]
    assert [x["data"] for x in lines(first)] == [{"n": 1}]
    assert [x["data"] for x in lines(second)] == [{"n": 2}]


def test_lines_are_flushed_immediately(tmp_path: Path) -> None:
    path = trace.start(TraceMode.FULL, tmp_path)
    trace.envelope({"n": 1})
    logging.getLogger("sma.x").debug("hello %s", "world")
    # read while still open: a crash right now loses nothing
    (env, log) = lines(path)
    assert re.fullmatch(r"\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d\.\d{3}Z", env["t"])
    assert log == {
        "t": log["t"],
        "type": "log",
        "level": "DEBUG",
        "logger": "sma.x",
        "msg": "hello world",
    }


# -- receiver: envelope and log lines interleaved -------------------------------------------


async def test_receiver_frames_interleave_with_route_lines(
    tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    path = trace.start(TraceMode.FULL, tmp_path)
    store = Store(tmp_path / "sma.sqlite3")
    store.sync_groups([ObservedGroup(rt.REST_ID, rt.INTERNAL, "Family", 4, True)])
    store.transition_group(rt.REST_ID, GroupState.ACTIVE, album_id=rt.ALBUM)
    async with running_fake() as fake:
        fake.blobs = {}
        signal = SignalClient(fake.url)

        async def sync() -> None:
            pass

        receiver = Receiver(signal, store, rt.SENDER, sync_groups=sync, wake_uploader=lambda: None)
        env = rt.envelope(rt.att("p1"), rt.att("f1", filename="x.jpg"), message="Beach")
        with caplog.at_level(logging.DEBUG, logger="sma"):
            await receiver.handle_frame(json.dumps({"envelope": env}))
            await receiver.handle_frame("not json")
        await signal.aclose()
    store.close()

    got = lines(path)
    assert [x["type"] for x in got][:2] == ["envelope", "log"]
    assert got[0]["data"] == {"envelope": env}
    route_line = got[1]["msg"]
    assert route_line.startswith("route: 1 job(s) ['p1']; dropped {'f1': 'sent as file'}; sync no")
    assert any(x["type"] == "log" and "enqueued 1 of 1" in x["msg"] for x in got)
    raw = [x for x in got if x["type"] == "envelope"][1]
    assert raw["data"] == {"raw": "not json"}
    assert route_line in caplog.text  # debug lines also reach the normal log


# -- redaction ---------------------------------------------------------------------------


def real_frames() -> list[dict[str, Any]]:
    """Envelopes in signal-cli-rest-api shape (see tests/test_route.py)."""
    group_photo = rt.envelope(
        rt.att("a"), rt.att("b", "video/mp4"), rt.att("f", filename="IMG_1.jpg"), message="Hi!"
    )
    group_photo["dataMessage"]["quote"] = {
        "id": rt.TS - 5,
        "author": "+4917012345678",
        "authorNumber": "+4917012345678",
        "authorUuid": rt.SENDER,
        "text": "the quoted text",
        "attachments": [],
    }
    group_photo["dataMessage"]["mentions"] = [
        {"name": "+4917012345678", "number": "+4917012345678", "uuid": rt.SENDER, "start": 0}
    ]
    numbered = rt.envelope(rt.att(), message="hello")
    numbered["source"] = "+4917012345678"
    numbered["sourceNumber"] = "+4917012345678"
    voice = rt.envelope(rt.att("v", "audio/aac", voice=True))
    view_once = rt.envelope(rt.att("o"), viewOnce=True)
    update = rt.envelope(gtype="UPDATE")
    direct = rt.envelope(rt.att("d"), group_id=None, message="psst")
    edit = rt.base() | {
        "editMessage": {"targetSentTimestamp": rt.TS - 1, "dataMessage": {"message": "fixed"}}
    }
    sync = rt.base() | {
        "syncMessage": {
            "sentMessage": {
                "destination": "+4917099999999",
                "destinationNumber": "+4917099999999",
                "destinationUuid": rt.SENDER,
                "message": "sent from my phone",
                "timestamp": rt.TS,
            }
        }
    }
    return [group_photo, numbered, voice, view_once, update, direct, edit, sync]


def test_redacts_texts_names_numbers_and_group_names() -> None:
    (photo, numbered, *_rest, edit, sync) = (redact(e, SALT) for e in real_frames())
    msg = photo["dataMessage"]
    assert msg["message"] == "<text:len=3>"
    assert msg["quote"]["text"] == "<text:len=15>"
    assert msg["quote"]["author"] == msg["quote"]["authorNumber"] == "<number>"
    assert msg["quote"]["authorUuid"] == rt.SENDER
    assert msg["mentions"][0]["number"] == "<number>"
    assert msg["mentions"][0]["name"].startswith("<name:")
    assert msg["groupInfo"]["groupName"].startswith("<group-name:")
    assert msg["groupInfo"]["groupId"] == rt.INTERNAL
    assert msg["groupInfo"]["type"] == "DELIVER"
    assert photo["sourceName"].startswith("<name:")
    assert photo["source"] == photo["sourceUuid"] == rt.SENDER  # UUIDs stay
    assert [a["filename"] for a in msg["attachments"]] == [None, None, "<filename>"]
    assert [a["contentType"] for a in msg["attachments"]] == [
        "image/jpeg",
        "video/mp4",
        "image/jpeg",
    ]
    assert msg["attachments"][0]["caption"] is None
    assert numbered["source"] == numbered["sourceNumber"] == "<number>"
    assert edit["editMessage"]["dataMessage"]["message"] == "<text:len=5>"
    sent = sync["syncMessage"]["sentMessage"]
    assert sent["destination"] == sent["destinationNumber"] == "<number>"
    assert sent["message"] == "<text:len=18>"
    text = json.dumps([redact(e, SALT) for e in real_frames()])
    for private in ("Hi!", "Alice", "Family", "4917012345678", "IMG_1", "psst", "quoted"):
        assert private not in text


def test_redaction_is_stable_within_a_run_and_salted_per_run() -> None:
    a = redact({"sourceName": "Alice", "x": {"name": "Alice"}}, SALT)
    b = redact({"sourceName": "Bob"}, SALT)
    assert a["sourceName"] == a["x"]["name"] != b["sourceName"]
    assert redact({"sourceName": "Alice"}, b"other salt")["sourceName"] != a["sourceName"]
    g = redact({"groupName": "Family"}, SALT)["groupName"]
    assert g == redact({"groupName": "Family"}, SALT)["groupName"]
    assert re.fullmatch(r"<group-name:[0-9a-f]{6}>", g)


def test_redaction_keeps_everything_else() -> None:
    e = rt.envelope(rt.att(), expiresInSeconds=30, viewOnce=False)
    r = redact(e, SALT)
    for k in ("source", "sourceUuid", "sourceNumber", "sourceDevice", "timestamp"):
        assert r[k] == e[k]
    for k in ("timestamp", "expiresInSeconds", "viewOnce", "isEndSession", "hasProfileKey"):
        assert r["dataMessage"][k] == e["dataMessage"][k]
    assert r["dataMessage"]["attachments"] == e["dataMessage"]["attachments"]
    assert redact({"raw": "garbage"}, SALT) == {"raw": "<text:len=7>"}
    assert redact([1, None, True, "+49 170 1234567"], SALT) == [1, None, True, "<number>"]
    assert e["sourceName"] == "Alice"  # input untouched


@pytest.mark.parametrize(
    "lookup",
    [rt.ACTIVE, rt.NOBODY, rt.lookup_for(rt.group(GroupState.PAUSED))],
    ids=["active", "unknown", "paused"],
)
@pytest.mark.parametrize("i", range(len(real_frames())))
def test_route_decides_the_same_on_redacted_envelopes(lookup: Any, i: int) -> None:
    original = real_frames()[i]
    before = route(original, lookup)
    after = route(redact(original, SALT), lookup)

    def decision(r: Any) -> Any:  # all but the description (built from redacted text)
        return (
            [
                (
                    j.attachment_id,
                    j.group_id,
                    j.album_id,
                    j.sender_aci,
                    j.message_ts,
                    j.content_type,
                )
                for j in r.jobs
            ],
            r.drop,
            r.sync,
            r.why,
            r.drop_why,
        )

    assert decision(after) == decision(before)


def test_private_log_arguments_are_redacted(
    tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    path = trace.start(TraceMode.REDACTED, tmp_path)
    with caplog.at_level(logging.DEBUG, logger="sma"):
        logging.getLogger("sma.uploader").debug("description %r", Private("Beach!\nAlice"))
    (line,) = lines(path)
    assert line["msg"] == "description '<text:len=12>'"
    trace.stop()
    path = trace.start(TraceMode.FULL, tmp_path, now=START)
    logging.getLogger("sma.uploader").debug("description %r", Private("Beach!\nAlice"))
    (line,) = lines(path)
    assert line["msg"] == "description 'Beach!\\nAlice'"


# -- secrets ---------------------------------------------------------------------------------


@pytest.mark.parametrize("mode", list(TraceMode))
async def test_secrets_never_in_the_trace(tmp_path: Path, mode: TraceMode) -> None:
    path = trace.start(mode, tmp_path)
    async with running_fake() as signal, running_immich() as immich:
        signal.groups = [rest_group("RmFtaWx5", "Family")]
        signal.blobs = {"p1": b"\xff\xd8 photo"}
        signal.accounts = [{"number": "", "aci": rt.SENDER}]
        h = Harness(tmp_path, signal, immich, insecure=True)  # logs the setup token
        token = h.web.setup_token
        assert token
        await h.setup()  # admin password and Immich key through the web
        h.store.sync_groups([ObservedGroup("group.YWJj", "abc", "Fam", 3, True)])
        album = immich.add_album("Family")
        h.store.transition_group("group.YWJj", GroupState.ACTIVE, album_id=album)
        h.store.enqueue(
            [NewJob("p1", "group.YWJj", album, rt.SENDER, rt.TS, "image/jpeg", "Hi\nAlice")]
        )
        assert h.service.immich is not None
        uploader = Uploader(h.signal_client, h.service.immich, h.store, rt.SENDER)
        (job,) = h.store.jobs([JobState.PENDING])
        await uploader.process(job)
        assert h.store.jobs([JobState.DONE])
        session_key = h.store.get_setting(Setting.SESSION_KEY)
        cookies = [c.value for c in h.client.cookies.jar if c.value]
        await h.aclose()
    content = path.read_text()
    assert "job 1: GET attachment: ok" in content  # the trace did record the run
    assert session_key
    assert cookies
    secrets = [token, PASSWORD, KEY, session_key, *cookies]
    for s in secrets:
        assert s not in content
