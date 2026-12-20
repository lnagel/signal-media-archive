from pathlib import Path

import pytest

from sma.__main__ import main
from sma.store import Setting, Store


def test_unknown_command_exits() -> None:
    with pytest.raises(SystemExit):
        main(["nope"])


def test_health_before_setup_passes(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("SMA_DATA_DIR", str(tmp_path))
    assert main(["health"]) == 0


def test_health_fails_when_signal_api_is_unreachable(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    monkeypatch.setenv("SMA_DATA_DIR", str(tmp_path))
    monkeypatch.setenv("SMA_SIGNAL_API", "http://127.0.0.1:1")
    store = Store(tmp_path / "sma.sqlite3")
    store.set_setting(Setting.BOT_ACI, "0a1b2c3d-4e5f-6071-8293-a4b5c6d7e8f9")
    store.close()
    assert main(["health"]) == 1
    assert "unhealthy:" in capsys.readouterr().err


def test_health_fails_when_db_cannot_open(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    (tmp_path / "file").write_text("")
    monkeypatch.setenv("SMA_DATA_DIR", str(tmp_path / "file" / "sub"))
    assert main(["health"]) == 1
