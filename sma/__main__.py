"""Entry point: ``python -m sma {serve,health,reset-password}``."""

import argparse
import asyncio
import logging
import sys

from sma import config, trace
from sma.health import problems
from sma.service import serve as run_service
from sma.signal_client import SignalClient
from sma.store import Store
from sma.web.session import hash_token, new_token

HEALTH_TIMEOUT_S = 10.0

log = logging.getLogger("sma")


def serve() -> int:
    """Run the service (receiver, uploader, groups, web)."""
    cfg = config.load()  # an invalid SMA_* value fails here, before anything starts
    if cfg.trace is None:
        return asyncio.run(run_service(cfg))
    path = trace.start(cfg.trace, cfg.data_dir)
    log.info("trace: SMA_TRACE=%s, debug trace in %s", cfg.trace, path)
    try:
        return asyncio.run(run_service(cfg))
    finally:
        trace.stop()


def health() -> int:
    """Docker healthcheck: exit 0 when healthy, 1 otherwise."""

    async def check() -> list[str]:
        cfg = config.load()
        if not cfg.db_path.exists():  # ``serve`` hasn't created it yet: nothing set up
            return []
        store = Store(cfg.db_path, read_only=True)  # never writes, migrates or sets pragmas
        signal = SignalClient(cfg.signal_api)
        try:
            async with asyncio.timeout(HEALTH_TIMEOUT_S):
                return await problems(store, signal)
        finally:
            await signal.aclose()
            store.close()

    try:
        found = asyncio.run(check())
    except Exception as e:
        found = [f"health check failed: {type(e).__name__}: {e}"]
    for p in found:
        print(f"unhealthy: {p}", file=sys.stderr)
    return 1 if found else 0


def reset_password() -> int:
    """Delete only the admin password hash and print a new one-time setup token.

    Runs as a second process next to ``serve`` (one short write transaction);
    the running web UI then redirects to the setup page, which asks only for
    the token and a new password.
    """
    cfg = config.load()
    if not cfg.db_path.exists():
        print("Setup was never completed: nothing to reset.", file=sys.stderr)
        return 1
    store = Store(cfg.db_path)
    try:
        token = new_token()
        if not store.reset_admin_password(hash_token(token)):
            print("Setup was never completed: nothing to reset.", file=sys.stderr)
            return 1
    finally:
        store.close()
    print(token)
    print("Open the admin UI and enter this token to set a new password.")
    return 0


COMMANDS = {"serve": serve, "health": health, "reset-password": reset_password}


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="sma", description="Signal Media Archive")
    parser.add_argument("command", choices=sorted(COMMANDS))
    args = parser.parse_args(argv)
    logging.basicConfig(
        level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s"
    )
    logging.getLogger("httpx2").setLevel(logging.WARNING)  # no line per request
    return COMMANDS[args.command]()


if __name__ == "__main__":
    sys.exit(main())
