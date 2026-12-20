"""Signal ACI (account identifier) normalisation."""

import re
import uuid

_HEX32 = re.compile(r"[0-9a-f]{32}")
_DASHED = re.compile(r"[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}")


def normalize_aci(value: str) -> str:
    """Return the ACI as a lower-case dashed UUID.

    Accepts the dashed form and the 32-hex form Signal Android shows (which
    signal-cli-rest-api rejects). Raises ``ValueError`` for anything else.
    """
    v = value.strip().lower()
    if not (_HEX32.fullmatch(v) or _DASHED.fullmatch(v)):
        raise ValueError(f"not a Signal ACI: {value!r}")
    return str(uuid.UUID(hex=v))
