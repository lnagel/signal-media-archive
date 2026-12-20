"""``python -m sma serve``: one asyncio process running every task.

- **web** runs from the start (slice 6: FastAPI under ``uvicorn.Server`` in this
  loop, see ``Service.web``), because setup happens there.
- **receiver** and **uploader** start once settings hold the bot ACI and the
  Immich URL and key; until then the service waits for ``settings_changed()``.
  Before they start: ``groups.sync()`` and the orphan cleanup (startup work).
- **SIGTERM** (I2): stop the receiver first and let the envelope in hand
  commit, then stop the uploader, then the web; all well within the 30 s
  ``stop_grace_period``.
"""

import asyncio
import contextlib
import logging
import signal as signals

from sma.config import Config
from sma.groups import Groups
from sma.immich_client import ImmichClient
from sma.orphans import cleanup
from sma.receiver import Receiver
from sma.signal_client import SignalClient
from sma.store import Setting, Store
from sma.uploader import Uploader

log = logging.getLogger(__name__)

RECEIVER_STOP_S = 10.0
UPLOADER_STOP_S = 15.0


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

    def settings_changed(self) -> None:
        """Called by the web UI after saving the ACI or the Immich URL/key."""
        self._settings_changed.set()

    def stop(self) -> None:
        """SIGTERM/SIGINT."""
        self._stopping.set()
        self._settings_changed.set()

    async def run(self) -> None:
        web = asyncio.create_task(self.web())
        try:
            setup = await self._wait_for_setup()
            if setup is not None:
                await self._run_workers(*setup)
        finally:
            web.cancel()  # last: after the receiver and the uploader
            await asyncio.gather(web, return_exceptions=True)
        log.info("serve: stopped")

    async def web(self) -> None:
        """The admin UI. Placeholder until slice 6 serves FastAPI here until ``stop()``."""
        await self._stopping.wait()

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

    async def _startup(self, groups: Groups) -> None:
        try:
            await groups.sync()
        except Exception:
            log.exception("startup: groups.sync() failed")
        try:
            await cleanup(self.signal, self.store)
        except Exception:
            log.exception("startup: orphan cleanup failed")

    async def _run_workers(self, aci: str, immich_url: str, immich_key: str) -> None:
        self.immich = immich = ImmichClient(immich_url, immich_key)
        self.groups = groups = Groups(self.signal, immich, self.store, aci)
        self.uploader = uploader = Uploader(self.signal, immich, self.store, aci)
        receiver = Receiver(
            self.signal, self.store, aci, sync_groups=groups.sync, wake_uploader=uploader.wake
        )
        try:
            await self._startup(groups)
            receiving = asyncio.create_task(receiver.run())
            uploading = asyncio.create_task(uploader.run())
            stopping = asyncio.create_task(self._stopping.wait())
            await asyncio.wait(
                {receiving, uploading, stopping}, return_when=asyncio.FIRST_COMPLETED
            )
            crashed = not self._stopping.is_set()
            if crashed:
                log.error("serve: a worker exited unexpectedly; shutting down")
            receiver.stop()
            await _finish(receiving, RECEIVER_STOP_S)
            uploader.stop()
            await _finish(uploading, UPLOADER_STOP_S)
            stopping.cancel()
            if crashed:
                raise RuntimeError("worker exited unexpectedly")
        finally:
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
