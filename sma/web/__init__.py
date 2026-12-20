"""The ``web`` task: the admin UI under uvicorn, inside the service's event loop."""

import contextlib
from collections.abc import Generator
from typing import TYPE_CHECKING

import uvicorn

from sma.web.app import create_app

if TYPE_CHECKING:
    from sma.service import Service

__all__ = ["create_app", "make_server"]


class _Server(uvicorn.Server):
    @contextlib.contextmanager
    def capture_signals(self) -> Generator[None]:
        """Leave SIGTERM/SIGINT to the service, so that the receiver stops first (I2)."""
        yield


def make_server(service: Service) -> uvicorn.Server:
    """uvicorn for ``create_app(service)``; stop it with ``server.should_exit = True``.

    ``X-Forwarded-*`` headers are honoured only from ``SMA_FORWARDED_ALLOW_IPS``
    (Traefik); when that is empty, from nobody.
    """
    cfg = service.cfg
    trusted = cfg.forwarded_allow_ips
    config = uvicorn.Config(
        create_app(service),
        host=cfg.host,
        port=cfg.port,
        proxy_headers=bool(trusted),
        forwarded_allow_ips=trusted,
        lifespan="off",
        log_config=None,  # keep the process's logging setup
        server_header=False,
    )
    return _Server(config)
