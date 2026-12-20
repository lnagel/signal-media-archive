"""Entry point: ``python -m sma {serve,health}``."""

import argparse
import asyncio
import logging
import sys

from sma import config
from sma.health import problems
from sma.service import serve as run_service
from sma.signal_client import SignalClient
from sma.store import Store

HEALTH_TIMEOUT_S = 10.0


def serve() -> int:
    """Run the service (receiver, uploader, groups, web)."""
    return asyncio.run(run_service(config.load()))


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


COMMANDS = {"serve": serve, "health": health}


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
