import sqlite3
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


def test_health_passes_when_signal_api_is_unreachable(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("SMA_DATA_DIR", str(tmp_path))
    monkeypatch.setenv("SMA_SIGNAL_API", "http://127.0.0.1:1")
    store = Store(tmp_path / "sma.sqlite3")
    store.set_setting(Setting.BOT_ACI, "0a1b2c3d-4e5f-6071-8293-a4b5c6d7e8f9")
    store.close()
    assert main(["health"]) == 0


def test_health_opens_the_database_read_only(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("SMA_DATA_DIR", str(tmp_path))
    monkeypatch.setenv("SMA_SIGNAL_API", "http://127.0.0.1:1")
    path = tmp_path / "sma.sqlite3"
    con = sqlite3.connect(path)  # an older schema, rollback journal: health must not touch it
    con.executescript(
        "CREATE TABLE settings (key TEXT PRIMARY KEY, value TEXT NOT NULL);"
        "CREATE TABLE jobs (state TEXT, created_at INTEGER);"
        "INSERT INTO settings VALUES ('bot_aci', '0a1b2c3d-4e5f-6071-8293-a4b5c6d7e8f9');"
    )
    con.close()
    before = path.read_bytes()
    assert main(["health"]) == 0
    assert path.read_bytes() == before  # not migrated, no WAL switch
    assert sorted(p.name for p in tmp_path.iterdir()) == ["sma.sqlite3"]


def test_health_before_first_serve_creates_nothing(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("SMA_DATA_DIR", str(tmp_path / "data"))
    assert main(["health"]) == 0
    assert not (tmp_path / "data").exists()


def test_health_fails_when_db_cannot_be_read(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    (tmp_path / "sma.sqlite3").write_bytes(b"not a database" * 100)
    monkeypatch.setenv("SMA_DATA_DIR", str(tmp_path))
    assert main(["health"]) == 1


def test_reset_password_needs_completed_setup(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    monkeypatch.setenv("SMA_DATA_DIR", str(tmp_path))
    assert main(["reset-password"]) == 1  # no database at all
    assert list(tmp_path.iterdir()) == []

    path = tmp_path / "sma.sqlite3"
    store = Store(path)
    store.set_setting(Setting.BOT_ACI, "0a1b2c3d-4e5f-6071-8293-a4b5c6d7e8f9")
    store.set_setting(Setting.SETUP_TOKEN_HASH, "first-run")  # setup still pending
    store.close()

    def dump() -> list[tuple[str, ...]]:
        con = sqlite3.connect(path)
        try:
            return [
                *con.execute("SELECT * FROM settings ORDER BY key"),
                *con.execute("SELECT * FROM audit_log"),
            ]
        finally:
            con.close()

    before = dump()
    capsys.readouterr()
    assert main(["reset-password"]) == 1
    out = capsys.readouterr()
    assert out.out == ""
    assert "never completed" in out.err
    assert dump() == before
