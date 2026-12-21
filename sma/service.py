"""``python -m sma serve``: one asyncio process running every task.

- **web** runs from the start (FastAPI under ``uvicorn.Server`` in this loop,
  see ``Service.web``), because setup happens there.
- **receiver** and **uploader** start once settings hold the bot ACI and the
  Immich URL and key; until then the service waits for ``settings_changed()``.
  Before they start: ``groups.sync()`` and the orphan cleanup (startup work).
  signal-api not reachable yet: one warning each, and the receiver runs
  ``groups.sync()`` once it connects.
- **Settings changed** after start (Immich URL/key on Status): the workers
  stop in the same order as on SIGTERM and start again with new clients. The
  old receiver is gone before the new one subscribes (I9).
- **SIGTERM** (I2): stop the receiver first and let the envelope in hand
  commit, then stop the uploader, then the web; all well within the 30 s
  ``stop_grace_period``. uvicorn doesn't install its own signal handlers.
"""

import asyncio
import contextlib
import logging
import signal as signals

import uvicorn

from sma.config import Config
from sma.groups import Groups
from sma.immich_client import ImmichClient
from sma.orphans import cleanup
from sma.receiver import Receiver
from sma.signal_client import SignalClient, log_failure
from sma.store import Setting, Store
from sma.uploader import Uploader
from sma.web import make_server

log = logging.getLogger(__name__)

RECEIVER_STOP_S = 10.0
UPLOADER_STOP_S = 15.0
WEB_STOP_S = 3.0


class Service:
    def __init__(self, cfg: Config, store: Store, signal: SignalClient) -> None:
        self.cfg = cfg
        self.store = store
        self.signal = signal
        # Set once configured; the web UI uses these for admin actions and Retry.
        self.immich: ImmichClient | None = None
        self.groups: Groups | None = None
        self.uploader: Uploader | None = None
        self._stopping = asyncio.Event()
        self._settings_changed = asyncio.Event()
        self._web_server: uvicorn.Server | None = None
        self._web_failed = False

    def settings_changed(self) -> None:
        """Called by the web UI after saving the ACI or the Immich URL/key."""
        self._settings_changed.set()

    def stop(self) -> None:
        """SIGTERM/SIGINT."""
        self._stopping.set()
        self._settings_changed.set()

    async def run(self) -> None:
        web = asyncio.create_task(self.web())
        web.add_done_callback(self._web_done)
        try:
            while (setup := await self._wait_for_setup()) is not None:
                if not await self._run_workers(*setup):
                    break
                log.info("serve: settings changed; restarting the workers")
        finally:
            await self._stop_web(web)  # last: after the receiver and the uploader
        if self._web_failed:
            raise RuntimeError("web server exited unexpectedly")
        log.info("serve: stopped")

    async def web(self) -> None:
        """The admin UI: uvicorn in this event loop until ``_stop_web``."""
        self._web_server = make_server(self)
        await self._web_server.serve()

    def _web_done(self, task: asyncio.Task[None]) -> None:
        if not self._stopping.is_set():
            log.error("serve: web server exited unexpectedly; shutting down")
            self._web_failed = True
            self.stop()

    async def _stop_web(self, task: asyncio.Task[None]) -> None:
        if self._web_server is not None:
            self._web_server.should_exit = True
        try:
            await asyncio.wait_for(task, WEB_STOP_S)
        except TimeoutError:
            log.warning("serve: web did not stop within %.0f s, cancelled", WEB_STOP_S)
        except Exception:
            log.exception("serve: web failed")
            self._web_failed = True

    def _setup(self) -> tuple[str, str, str] | None:
        aci = self.store.get_setting(Setting.BOT_ACI)
        url = self.store.get_setting(Setting.IMMICH_URL)
        key = self.store.get_setting(Setting.IMMICH_KEY)
        return (aci, url, key) if aci and url and key else None

    async def _wait_for_setup(self) -> tuple[str, str, str] | None:
        while not self._stopping.is_set():
            self._settings_changed.clear()
            if (setup := self._setup()) is not None:
                return setup
            log.info("serve: waiting for setup (bot ACI, Immich URL and key) in the web UI")
            await self._settings_changed.wait()
        return None

    async def _startup(self, groups: Groups) -> bool:
        """Startup work; False if ``groups.sync()`` failed (the receiver syncs on connect)."""
        synced = True
        try:
            await groups.sync()
        except Exception as e:
            log_failure(log, "startup: groups.sync()", e)
            synced = False
        try:
            await cleanup(self.signal, self.store)
        except Exception as e:
            log_failure(log, "startup: orphan cleanup", e)
        return synced

    async def _run_workers(self, aci: str, immich_url: str, immich_key: str) -> bool:
        """Run receiver + uploader until stop (False) or ``settings_changed()`` (True)."""
        self.immich = immich = ImmichClient(immich_url, immich_key)
        self.groups = groups = Groups(self.signal, immich, self.store, aci)
        self.uploader = uploader = Uploader(self.signal, immich, self.store, aci)
        try:
            synced = await self._startup(groups)
            receiver = Receiver(
                self.signal,
                self.store,
                aci,
                sync_groups=groups.sync,
                wake_uploader=uploader.wake,
                sync_on_connect=not synced,
            )
            receiving = asyncio.create_task(receiver.run())
            uploading = asyncio.create_task(uploader.run())
            # stop() sets _settings_changed too, so this also wakes on SIGTERM.
            changed = asyncio.create_task(self._settings_changed.wait())
            await asyncio.wait({receiving, uploading, changed}, return_when=asyncio.FIRST_COMPLETED)
            restart = changed.done() and not self._stopping.is_set()
            crashed = not changed.done()
            if crashed:
                log.error("serve: a worker exited unexpectedly; shutting down")
            receiver.stop()
            await _finish(receiving, RECEIVER_STOP_S)
            uploader.stop()
            await _finish(uploading, UPLOADER_STOP_S)
            changed.cancel()
            if crashed:
                raise RuntimeError("worker exited unexpectedly")
            return restart
        finally:
            self.immich = self.groups = self.uploader = None
            await immich.aclose()


async def _finish(task: asyncio.Task[None], timeout_s: float) -> None:
    """Wait for a stopping task; cancel it after ``timeout_s`` (every job step is idempotent)."""
    try:
        await asyncio.wait_for(task, timeout_s)
    except TimeoutError:
        log.warning("serve: task did not stop within %.0f s, cancelled", timeout_s)
    except Exception:
        log.exception("serve: task failed")


async def serve(cfg: Config) -> int:
    store = Store(cfg.db_path)
    signal = SignalClient(cfg.signal_api)
    service = Service(cfg, store, signal)
    loop = asyncio.get_running_loop()
    for sig in (signals.SIGTERM, signals.SIGINT):
        loop.add_signal_handler(sig, service.stop)
    try:
        await service.run()
    except Exception:
        log.exception("serve: failed")
        return 1
    finally:
        for sig in (signals.SIGTERM, signals.SIGINT):
            with contextlib.suppress(Exception):
                loop.remove_signal_handler(sig)
        await signal.aclose()
        store.close()
    return 0
