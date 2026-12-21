"""Runtime configuration from the environment.

Only what must exist before the admin UI can run lives here. Everything else
(Immich URL and key, bot ACI, admin password hash, profile name, username,
username link, session signing key) is stored in SQLite settings, see
``store.Setting``.
"""

import os
from collections.abc import Mapping
from dataclasses import dataclass
from pathlib import Path

from sma.trace import TraceMode

_TRUE = {"1", "true", "yes", "on"}
_FALSE = {"", "0", "false", "no", "off"}


@dataclass(frozen=True, slots=True)
class Config:
    data_dir: Path = Path("/data")
    signal_api: str = "http://signal-api:8080"
    host: str = "0.0.0.0"  # noqa: S104 - container listens on its own network only
    port: int = 8000
    # Local testing without Traefik/TLS only: session cookie without `Secure`, no HSTS.
    insecure_http: bool = False
    # Peers whose X-Forwarded-* headers uvicorn trusts (Traefik): comma-separated
    # IPs or CIDRs. Empty (the default): no proxy headers are trusted at all.
    forwarded_allow_ips: str = ""
    # Debug trace file under data_dir/trace (see sma.trace); None: off.
    trace: TraceMode | None = None

    @property
    def db_path(self) -> Path:
        return self.data_dir / "sma.sqlite3"


def _bool(name: str, value: str) -> bool:
    v = value.strip().lower()
    if v in _TRUE:
        return True
    if v in _FALSE:
        return False
    raise ValueError(f"{name}: expected a boolean, got {value!r}")


def _trace(value: str) -> TraceMode | None:
    v = value.strip().lower()
    if not v:
        return None
    try:
        return TraceMode(v)
    except ValueError:
        raise ValueError(
            f"SMA_TRACE: expected 'full', 'redacted' or empty, got {value!r}"
        ) from None


def load(env: Mapping[str, str] = os.environ) -> Config:
    """Build the config from ``SMA_*`` environment variables."""
    d = Config()
    port = env.get("SMA_PORT", str(d.port))
    try:
        port_num = int(port)
    except ValueError:
        raise ValueError(f"SMA_PORT: expected an integer, got {port!r}") from None
    return Config(
        data_dir=Path(env.get("SMA_DATA_DIR", str(d.data_dir))),
        signal_api=env.get("SMA_SIGNAL_API", d.signal_api).rstrip("/"),
        host=env.get("SMA_HOST", d.host),
        port=port_num,
        insecure_http=_bool("SMA_INSECURE_HTTP", env.get("SMA_INSECURE_HTTP", "")),
        forwarded_allow_ips=env.get("SMA_FORWARDED_ALLOW_IPS", "").strip(),
        trace=_trace(env.get("SMA_TRACE", "")),
    )
