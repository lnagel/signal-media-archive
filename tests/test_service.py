"""Serve-level smoke tests: fake signal-api + fake Immich, the real task wiring."""

import asyncio
import logging
import os
import signal
import sys
from collections.abc import Callable
from pathlib import Path

import pytest

from sma.config import Config
from sma.groups import Groups
from sma.immich_client import ImmichClient
from sma.service import Service
from sma.signal_client import SignalClient
from sma.store import GroupState, JobState, Setting, Store
from tests.fake_immich import KEY, FakeImmich, running_immich
from tests.fake_signal_api import CLOSE, FakeSignalApi, running_fake

ACI = "0a1b2c3d-4e5f-6071-8293-a4b5c6d7e8f9"
SENDER = "11111111-2222-3333-4444-555555555555"
TS = 1766226755654
INTERNAL = "RmFtaWx5"
GID = "group.Um1GdGFXeDU="


async def until(cond: Callable[[], bool], limit_s: float = 10.0) -> None:
    async with asyncio.timeout(limit_s):
        while not cond():  # noqa: ASYNC110 - polling state owned by the code under test
            await asyncio.sleep(0.02)


def photo_frame(*ids: str) -> dict:
    return {
        "account": ACI,
        "envelope": {
            "sourceUuid": SENDER,
            "timestamp": TS,
            "dataMessage": {
                "timestamp": TS,
                "groupInfo": {"groupId": INTERNAL, "type": "DELIVER"},
                "attachments": [
                    {"id": i, "contentType": "image/jpeg", "filename": None, "isVoiceNote": False}
                    for i in ids
                ],
            },
        },
    }


def configure(store: Store, immich: FakeImmich) -> None:
    store.set_setting(Setting.BOT_ACI, ACI)
    store.set_setting(Setting.IMMICH_URL, immich.url)
    store.set_setting(Setting.IMMICH_KEY, KEY)


def prepare(fake: FakeSignalApi) -> None:
    fake.groups = [
        {"id": GID, "internal_id": INTERNAL, "name": "Family", "members": ["a"], "member": True}
    ]
    fake.blobs = {"orphan": b"x"}


async def test_envelope_to_album_to_receipt(tmp_path: Path) -> None:
    store = Store(tmp_path / "sma.sqlite3")
    async with running_fake() as fake, running_immich() as immich:
        prepare(fake)
        signal_client = SignalClient(fake.url)
        service = Service(Config(data_dir=tmp_path, host="127.0.0.1", port=0), store, signal_client)
        task = asyncio.create_task(service.run())

        await asyncio.sleep(0.2)
        assert fake.requests == []  # not configured yet: nothing starts
        assert fake.connections == []

        configure(store, immich)
        service.settings_changed()
        await until(lambda: len(fake.connections) == 1)
        assert fake.connections == [ACI]
        assert fake.calls("GET", "/v1/groups/")  # startup sync
        assert fake.calls("GET", "/v1/attachments")  # startup orphan pass
        assert store.observe_orphans(["orphan"])[0].attachment_id == "orphan"

        assert service.groups is not None
        g = await service.groups.approve(GID, new_album_name="Family")
        assert g.state is GroupState.ACTIVE
        assert g.album_id is not None

        blobs = fake.blobs
        assert blobs is not None
        blobs.update({"p1": b"\xff\xd8 one", "p2": b"\xff\xd8 two"})
        fake.send(photo_frame("p1", "p2"))
        await until(lambda: fake.receipts == [(SENDER, TS)])
        album = immich.albums[g.album_id]
        assert len(album.assets) == 2
        assert sorted(blobs) == ["orphan"]
        assert [j.state for j in store.jobs(list(JobState))] == [JobState.DONE] * 2

        service.stop()
        await asyncio.wait_for(task, 5)
        assert task.exception() is None
        await signal_client.aclose()
    store.close()


async def test_settings_change_restarts_workers_with_new_immich(tmp_path: Path) -> None:
    store = Store(tmp_path / "sma.sqlite3")
    async with running_fake() as fake, running_immich() as old, running_immich() as new:
        prepare(fake)
        configure(store, old)
        signal_client = SignalClient(fake.url)
        cfg = Config(data_dir=tmp_path, host="127.0.0.1", port=0)
        service = Service(cfg, store, signal_client)
        task = asyncio.create_task(service.run())
        await until(lambda: len(fake.connections) == 1)
        web = service._web_server
        assert web is not None
        assert web.started  # the admin UI runs in the same loop

        store.set_setting(Setting.IMMICH_URL, new.url)  # what POST /settings/immich does
        service.settings_changed()
        await until(lambda: len(fake.connections) == 2)  # receiver reconnected
        assert service.groups is not None
        g = await service.groups.approve(GID, new_album_name="Family")
        assert g.album_id in new.albums  # the new client is in use
        assert old.albums == {}
        assert service._web_server is web  # the web isn't restarted

        service.stop()
        await asyncio.wait_for(task, 5)
        fake.send(CLOSE)  # release the fake's handler of the first connection, too
        await signal_client.aclose()
    store.close()


def offline_service(tmp_path: Path) -> tuple[Service, Groups]:
    store = Store(tmp_path / "sma.sqlite3")
    signal_client = SignalClient("http://127.0.0.1:1")  # nothing listens: signal-api starting
    service = Service(Config(data_dir=tmp_path, host="127.0.0.1", port=0), store, signal_client)
    groups = Groups(signal_client, ImmichClient("http://127.0.0.1:1", KEY), store, ACI)
    return service, groups


async def test_startup_with_signal_api_unreachable_logs_one_line_each(
    tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    service, groups = offline_service(tmp_path)
    assert await service._startup(groups) is False  # the receiver syncs once connected
    assert [(r.levelno, r.getMessage(), r.exc_info) for r in caplog.records] == [
        (
            logging.WARNING,
            "startup: groups.sync() skipped: signal-api not reachable (ConnectError)",
            None,
        ),
        (
            logging.WARNING,
            "startup: orphan cleanup skipped: signal-api not reachable (ConnectError)",
            None,
        ),
    ]
    await service.signal.aclose()
    service.store.close()


async def test_startup_unexpected_error_keeps_traceback(
    tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    service, groups = offline_service(tmp_path)

    async def boom() -> None:
        raise RuntimeError("bug")

    groups.sync = boom  # type: ignore[method-assign]
    assert await service._startup(groups) is False
    (record,) = [r for r in caplog.records if "groups.sync()" in r.getMessage()]
    assert record.levelno == logging.ERROR
    assert record.getMessage() == "startup: groups.sync() failed"
    assert record.exc_info is not None
    await service.signal.aclose()
    service.store.close()


async def test_stop_before_setup_returns(tmp_path: Path) -> None:
    store = Store(tmp_path / "sma.sqlite3")
    service = Service(
        Config(data_dir=tmp_path, host="127.0.0.1", port=0),
        store,
        SignalClient("http://127.0.0.1:1"),
    )
    task = asyncio.create_task(service.run())
    await asyncio.sleep(0.05)
    service.stop()
    await asyncio.wait_for(task, 2)
    store.close()


async def test_sigterm_exits_cleanly(tmp_path: Path) -> None:
    """``python -m sma serve`` as a process: SIGTERM -> clean exit well within 30 s."""
    async with running_fake() as fake, running_immich() as immich:
        prepare(fake)
        store = Store(tmp_path / "sma.sqlite3")
        configure(store, immich)
        store.close()
        env = {
            **os.environ,
            "SMA_DATA_DIR": str(tmp_path),
            "SMA_SIGNAL_API": fake.url,
            "SMA_HOST": "127.0.0.1",
            "SMA_PORT": "0",
        }
        proc = await asyncio.create_subprocess_exec(
            sys.executable, "-m", "sma", "serve", env=env, stderr=asyncio.subprocess.PIPE
        )
        await until(lambda: len(fake.connections) == 1, limit_s=20)
        proc.send_signal(signal.SIGTERM)
        _, stderr = await asyncio.wait_for(proc.communicate(), 30)
        log = stderr.decode()
        assert proc.returncode == 0, log
        assert log.index("receive: stopped") < log.index("uploader: stopped")
        assert "serve: stopped" in log
