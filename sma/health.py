"""``python -m sma health``: the Docker healthcheck.

Fails only when the bot account isn't registered (``GET /v1/accounts`` lacks
the ACI from settings) or the oldest pending job is older than 30 min. Before
setup has stored an ACI there is nothing to check yet: an openable database
is healthy, so the container can be set up through the UI.
"""

from sma.aci import normalize_aci
from sma.signal_client import SignalClient
from sma.store import Setting, Store, now_ms

MAX_PENDING_AGE_MS = 30 * 60 * 1000


async def problems(store: Store, signal: SignalClient, *, now: int | None = None) -> list[str]:
    """Reasons the service is unhealthy; empty when healthy."""
    t = now_ms() if now is None else now
    aci = store.get_setting(Setting.BOT_ACI)
    if aci is None:
        return []
    found: list[str] = []
    oldest = store.oldest_pending_created_at()
    if oldest is not None and t - oldest > MAX_PENDING_AGE_MS:
        found.append(f"oldest pending job is {(t - oldest) // 60_000} min old")
    try:
        accounts = await signal.accounts()
    except Exception as e:
        found.append(f"signal-api: GET /v1/accounts failed: {type(e).__name__}")
    else:
        if normalize_aci(aci) not in {a.aci.lower() for a in accounts}:
            found.append("bot account is not registered in signal-api")
    return found
