from pathlib import Path

import pytest

from sma.aci import normalize_aci
from sma.config import Config, load


def test_defaults() -> None:
    c = load({})
    assert c == Config()
    assert c.data_dir == Path("/data")
    assert c.signal_api == "http://signal-api:8080"
    assert c.port == 8000
    assert c.insecure_http is False
    assert c.forwarded_allow_ips == ""  # no proxy trusted
    assert c.db_path == Path("/data/sma.sqlite3")


def test_overrides() -> None:
    c = load(
        {
            "SMA_DATA_DIR": "/var/lib/sma-test",
            "SMA_SIGNAL_API": "http://localhost:9000/",
            "SMA_HOST": "127.0.0.1",
            "SMA_PORT": "8123",
            "SMA_INSECURE_HTTP": "true",
            "SMA_FORWARDED_ALLOW_IPS": " 172.30.0.0/24 ",
        }
    )
    assert c == Config(
        Path("/var/lib/sma-test"), "http://localhost:9000", "127.0.0.1", 8123, True, "172.30.0.0/24"
    )


@pytest.mark.parametrize("env", [{"SMA_PORT": "x"}, {"SMA_INSECURE_HTTP": "maybe"}])
def test_invalid(env: dict[str, str]) -> None:
    with pytest.raises(ValueError, match="SMA_"):
        load(env)


DASHED = "0a1b2c3d-4e5f-6071-8293-a4b5c6d7e8f9"


@pytest.mark.parametrize(
    "value",
    [DASHED, DASHED.upper(), DASHED.replace("-", ""), f"  {DASHED.replace('-', '').upper()} "],
)
def test_normalize_aci(value: str) -> None:
    assert normalize_aci(value) == DASHED


@pytest.mark.parametrize(
    "value",
    [
        "",
        "+491701234567",
        DASHED[:-1],
        DASHED + "0",
        f"{{{DASHED}}}",
        f"urn:uuid:{DASHED}",
        "g" * 32,
    ],
)
def test_normalize_aci_rejects(value: str) -> None:
    with pytest.raises(ValueError, match="ACI"):
        normalize_aci(value)
