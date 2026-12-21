"""Admin web UI: ASGI app in this event loop, fake signal-api + fake Immich."""

import logging
import re
import sqlite3
from collections.abc import AsyncIterator
from pathlib import Path
from typing import Any

import httpx2
import pytest

from sma.__main__ import main
from sma.config import Config
from sma.groups import Groups
from sma.immich_client import ImmichClient
from sma.service import Service
from sma.signal_client import SignalClient
from sma.store import GroupState, JobState, NewJob, ObservedGroup, Setting, Store
from sma.uploader import Uploader
from sma.web import create_app
from sma.web.app import NEW_ALBUM, Web, _immich_url_error
from sma.web.session import COOKIE, hash_token
from tests.fake_immich import KEY, ME, OTHER, FakeImmich, running_immich
from tests.fake_signal_api import FakeSignalApi, running_fake

ACI = "0a1b2c3d-4e5f-6071-8293-a4b5c6d7e8f9"
ACI_HEX = ACI.replace("-", "").upper()  # as Signal Android shows it
PASSWORD = "correct horse battery"
SENDER = "11111111-2222-3333-4444-555555555555"
GID = "group.RmFtaWx5"


def rest_group(gid: str, name: str, member: bool = True) -> dict[str, Any]:
    return {
        "id": f"group.{gid}",
        "internal_id": gid,
        "name": name,
        "members": ["a", "b", "c"],
        "member": member,
    }


def csrf_of(html: str) -> str:
    m = re.search(r'name="csrf" value="([^"]+)"', html)
    assert m, html
    return m.group(1)


class Harness:
    def __init__(
        self, tmp_path: Path, signal: FakeSignalApi, immich: FakeImmich, *, insecure: bool
    ) -> None:
        self.store = Store(tmp_path / "sma.sqlite3")
        self.signal = signal
        self.immich = immich
        self.signal_client = SignalClient(signal.url)
        cfg = Config(data_dir=tmp_path, insecure_http=insecure)
        self.service = Service(cfg, self.store, self.signal_client)
        self.app = create_app(self.service)
        scheme = "http" if insecure else "https"
        self.client = self.new_client(scheme)

    def new_client(self, scheme: str = "https") -> httpx2.AsyncClient:
        return httpx2.AsyncClient(
            transport=httpx2.ASGITransport(app=self.app), base_url=f"{scheme}://sma.test"
        )

    @property
    def web(self) -> Web:
        return self.app.state.web

    def start_workers(self) -> None:
        """What ``Service._run_workers`` sets up, without running the loops."""
        immich = ImmichClient(self.immich.url, KEY)
        self.service.immich = immich
        self.service.groups = Groups(self.signal_client, immich, self.store, ACI)
        self.service.uploader = Uploader(self.signal_client, immich, self.store, ACI)

    async def csrf(self, path: str = "/status") -> str:
        r = await self.client.get(path)
        assert r.status_code == 200, (path, r.status_code, r.headers.get("location"))
        return csrf_of(r.text)

    async def post(self, path: str, data: dict[str, str], *, page: str = "/status") -> Any:
        return await self.client.post(path, data={"csrf": await self.csrf(page), **data})

    def setup_form(self, csrf: str, **override: str) -> dict[str, str]:
        assert self.web.setup_token is not None
        return {
            "csrf": csrf,
            "token": self.web.setup_token,
            "password": PASSWORD,
            "password_confirm": PASSWORD,
            "immich_url": self.immich.url,
            "immich_key": KEY,
            "bot_aci": ACI_HEX,
        } | override

    async def setup(self) -> None:
        r = await self.client.post("/setup", data=self.setup_form(await self.csrf("/setup")))
        assert r.status_code == 303, r.text
        self.start_workers()

    def audit_log_entry(self, action: str) -> Any:
        return next(a for a in self.store.audit_log() if a.action == action)

    def audit_actions(self) -> list[str]:
        return [a.action for a in self.store.audit_log()]

    async def aclose(self) -> None:
        await self.client.aclose()
        if self.service.immich is not None:
            await self.service.immich.aclose()
        await self.signal_client.aclose()
        self.store.close()


@pytest.fixture
async def fakes() -> AsyncIterator[tuple[FakeSignalApi, FakeImmich]]:
    async with running_fake() as signal, running_immich() as immich:
        signal.groups = [rest_group("RmFtaWx5", "Family")]
        signal.blobs = {}
        signal.accounts = [{"number": "", "aci": ACI}]
        yield signal, immich


@pytest.fixture
async def h(tmp_path: Path, fakes: tuple[FakeSignalApi, FakeImmich]) -> AsyncIterator[Harness]:
    # The fake Immich speaks plain http://, which only SMA_INSECURE_HTTP accepts
    # (I7). Secure mode is covered by test_secure_mode_flags_and_https_only_immich.
    harness = Harness(tmp_path, *fakes, insecure=True)
    yield harness
    await harness.aclose()


@pytest.fixture
async def admin(h: Harness) -> Harness:
    await h.setup()
    return h


# -- setup -------------------------------------------------------------------------


async def test_setup_flow(h: Harness, caplog: pytest.LogCaptureFixture) -> None:
    r = await h.client.get("/status")
    assert (r.status_code, r.headers["location"]) == (303, "/setup")
    r = await h.client.get("/login")
    assert r.headers["location"] == "/setup"
    csrf = await h.csrf("/setup")

    async def attempt(status: int, text: str, **override: str) -> None:
        r = await h.client.post("/setup", data=h.setup_form(csrf, **override))
        assert r.status_code == status
        assert text in r.text
        assert h.store.get_setting(Setting.ADMIN_PASSWORD_HASH) is None

    await attempt(403, "Wrong setup token", token="nope")
    await attempt(400, "at least 12", password="short", password_confirm="short")
    await attempt(400, "match", password_confirm="something else entirely")
    await attempt(400, "bot ACI", bot_aci="+491701234567")
    await attempt(400, "Immich test", immich_key="wrong-key")
    assert "setup_failed" in h.audit_actions()
    assert not h.service._settings_changed.is_set()

    r = await h.client.post("/setup", data=h.setup_form(csrf))
    assert (r.status_code, r.headers["location"]) == (303, "/status")
    assert h.store.get_setting(Setting.BOT_ACI) == ACI  # normalised from the hex form
    assert h.store.get_setting(Setting.IMMICH_URL) == h.immich.url
    assert h.store.get_setting(Setting.IMMICH_KEY) == KEY
    assert (h.store.get_setting(Setting.ADMIN_PASSWORD_HASH) or "").startswith("$argon2")
    assert h.immich.calls("GET", "/api/albums") == 2  # the wrong key, then the right one
    assert h.service._settings_changed.is_set()
    assert h.web.setup_token is None
    assert "setup" in h.audit_actions()

    r = await h.client.get("/status")  # logged in by the setup
    assert r.status_code == 200
    assert "Setup complete" in r.text
    r = await h.client.get("/setup")  # one-time
    assert r.headers["location"] == "/login"

    # A restart with an admin password logs no token.
    with caplog.at_level(logging.WARNING, logger="sma.web.app"):
        assert create_app(h.service).state.web.setup_token is None
    assert "setup token" not in caplog.text


async def test_setup_token_is_logged_on_first_start(
    tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    store = Store(tmp_path / "sma.sqlite3")
    with caplog.at_level(logging.WARNING, logger="sma.web.app"):
        app = create_app(Service(Config(data_dir=tmp_path), store, SignalClient("http://x")))
    token = app.state.web.setup_token
    assert token
    assert token in caplog.text
    assert store.get_setting(Setting.SESSION_KEY)  # signing key stored in settings
    store.close()


def test_setup_token_is_stored_hashed(tmp_path: Path) -> None:
    store = Store(tmp_path / "sma.sqlite3")
    app = create_app(Service(Config(data_dir=tmp_path), store, SignalClient("http://x")))
    token = app.state.web.setup_token
    assert store.get_setting(Setting.SETUP_TOKEN_HASH) == hash_token(token)
    assert token not in str(store._db.execute("SELECT * FROM settings").fetchall())
    store.close()


# -- reset-password ------------------------------------------------------------------

RESET_KEYS = (Setting.ADMIN_PASSWORD_HASH, Setting.SETUP_TOKEN_HASH)


def snapshot(path: Path) -> dict[str, list[tuple[Any, ...]]]:
    """Every settings row except the password/token keys, all groups and jobs."""
    con = sqlite3.connect(path)
    try:
        return {
            "settings": con.execute(
                "SELECT * FROM settings WHERE key NOT IN (?, ?) ORDER BY key", RESET_KEYS
            ).fetchall(),
            "groups": con.execute("SELECT * FROM groups ORDER BY id").fetchall(),
            "jobs": con.execute("SELECT * FROM jobs ORDER BY id").fetchall(),
        }
    finally:
        con.close()


def reset_password(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> str:
    """``python -m sma reset-password`` (its own Store connection); returns the token."""
    monkeypatch.setenv("SMA_DATA_DIR", str(tmp_path))
    capsys.readouterr()
    assert main(["reset-password"]) == 0
    token, instruction = capsys.readouterr().out.splitlines()
    assert "enter this token to set a new password" in instruction
    return token


async def test_reset_password_resets_only_the_password(
    admin: Harness,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    h = admin
    album = h.immich.add_album("Family")
    await h.post("/inbox/refresh", {}, page="/inbox")
    await h.post("/groups/approve", {"group_id": GID, "album": album}, page="/inbox")
    h.store.enqueue([NewJob("p1", GID, album, SENDER, 1, "image/jpeg")])
    for key, value in ((Setting.PROFILE_NAME, "Archive"), (Setting.USERNAME, "archive.01")):
        h.store.set_setting(key, value)
    h.store.set_setting(Setting.USERNAME_LINK, "https://signal.me/#eu/x")
    h.store.set_setting(Setting.IMMICH_USER_ID, ME)
    h.service._settings_changed.clear()
    old_hash = h.store.get_setting(Setting.ADMIN_PASSWORD_HASH)
    before = snapshot(tmp_path / "sma.sqlite3")
    assert len(before["groups"]) == 1
    assert len(before["jobs"]) == 1

    token = reset_password(tmp_path, monkeypatch, capsys)
    assert h.store.get_setting(Setting.ADMIN_PASSWORD_HASH) is None
    assert h.store.get_setting(Setting.SETUP_TOKEN_HASH) == hash_token(token)
    assert h.audit_log_entry("password_reset").actor == "cli"
    assert snapshot(tmp_path / "sma.sqlite3") == before

    # The running app sees it at once: the logged-in session lands on setup.
    for path in ("/status", "/groups", "/login"):
        assert (await h.client.get(path)).headers["location"] == "/setup", path
    page = (await h.client.get("/setup")).text
    assert "Set a new admin password" in page
    for absent in ("immich_url", "immich_key", "bot_aci"):
        assert absent not in page
    csrf = csrf_of(page)

    def form(**override: str) -> dict[str, str]:
        base = {"token": token, "password": "new password 123", "password_confirm": ""}
        base["password_confirm"] = override.get("password", base["password"])
        return {"csrf": csrf} | base | override

    r = await h.client.post("/setup", data=form(token="nope"))
    assert r.status_code == 403
    assert h.store._db.execute("SELECT login_failures FROM runtime").fetchone()[0] == 1
    r = await h.client.post("/setup", data=form(password="short", password_confirm="short"))
    assert r.status_code == 400
    # Extra first-run fields are ignored in reset mode.
    r = await h.client.post("/setup", data=form(immich_url="https://evil.test", bot_aci=SENDER))
    assert (r.status_code, r.headers["location"]) == (303, "/status")
    new_hash = h.store.get_setting(Setting.ADMIN_PASSWORD_HASH) or ""
    assert new_hash.startswith("$argon2")
    assert new_hash != old_hash
    assert h.store.get_setting(Setting.SETUP_TOKEN_HASH) is None  # consumed
    assert h.audit_actions()[0] == "password_set"
    assert snapshot(tmp_path / "sma.sqlite3") == before
    assert not h.service._settings_changed.is_set()
    assert (await h.client.get("/status")).status_code == 200

    # The token works once: setup is closed again; the new password logs in.
    r = await h.client.post("/setup", data=form(csrf=await h.csrf()))  # login rotated CSRF
    assert r.headers["location"] == "/login"
    await h.client.post("/logout", data={"csrf": await h.csrf()})
    r = await h.client.post(
        "/login", data={"csrf": await h.csrf("/login"), "password": "new password 123"}
    )
    assert (r.status_code, r.headers["location"]) == (303, "/status")


async def test_existing_session_survives_a_reset(
    admin: Harness,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    h = admin
    other = h.new_client("http")
    other.cookies = h.client.cookies  # a second browser, logged in before the reset
    token = reset_password(tmp_path, monkeypatch, capsys)
    assert (await other.get("/status")).headers["location"] == "/setup"
    data = {"csrf": await h.csrf("/setup"), "token": token}
    data |= {"password": "new password 123", "password_confirm": "new password 123"}
    assert (await h.client.post("/setup", data=data)).status_code == 303
    assert (await other.get("/status")).status_code == 200  # signing key unchanged
    await other.aclose()


async def test_wrong_reset_tokens_lock_out(
    admin: Harness,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    h = admin
    token = reset_password(tmp_path, monkeypatch, capsys)
    csrf = await h.csrf("/setup")
    data = {"csrf": csrf, "password": "new password 123", "password_confirm": "new password 123"}
    for _ in range(4):
        assert (await h.client.post("/setup", data=data | {"token": "x"})).status_code == 403
    assert (await h.client.post("/setup", data=data | {"token": "x"})).status_code == 429
    r = await h.client.post("/setup", data=data | {"token": token})
    assert r.status_code == 429  # even the right token, while locked
    assert h.store.get_setting(Setting.ADMIN_PASSWORD_HASH) is None
    assert h.audit_actions().count("setup_failed") == 5


# -- login, sessions, CSRF, headers ----------------------------------------------------


async def test_login_and_lockout(admin: Harness) -> None:
    h = admin
    r = await h.client.post("/logout", data={"csrf": await h.csrf()})
    assert r.headers["location"] == "/login"
    assert (await h.client.get("/status")).headers["location"] == "/login"

    csrf = await h.csrf("/login")
    for _ in range(4):
        r = await h.client.post("/login", data={"csrf": csrf, "password": "wrong"})
        assert r.status_code == 401
    r = await h.client.post("/login", data={"csrf": csrf, "password": "wrong"})
    assert r.status_code == 429
    assert "locked for 15 minutes" in r.text
    r = await h.client.post("/login", data={"csrf": csrf, "password": PASSWORD})
    assert r.status_code == 429  # even the right password, while locked
    assert h.audit_actions().count("login_failed") == 5

    h.store._db.execute("UPDATE runtime SET login_locked_until = 1")  # 15 min later
    r = await h.client.post("/login", data={"csrf": csrf, "password": PASSWORD})
    assert (r.status_code, r.headers["location"]) == (303, "/status")
    assert (await h.client.get("/status")).status_code == 200
    assert h.audit_actions()[0] == "login"


async def test_csrf_rejected(admin: Harness) -> None:
    h = admin
    h.store.sync_groups([])
    await h.post("/inbox/refresh", {})  # the group exists now
    for data in ({}, {"csrf": "forged"}):
        r = await h.client.post("/groups/decline", data={"group_id": GID, **data})
        assert r.status_code == 403
    other = h.new_client()  # a valid token, but of another session
    other_csrf = csrf_of((await other.get("/login")).text)
    r = await h.client.post("/groups/decline", data={"group_id": GID, "csrf": other_csrf})
    assert r.status_code == 403
    await other.aclose()
    r = await h.client.post("/login", data={"password": PASSWORD})
    assert r.status_code == 403
    assert h.signal.calls("POST", "/v1/groups/") == []
    group = h.store.group(GID)
    assert group is not None
    assert group.state is GroupState.NEEDS_REVIEW


async def test_secure_mode_flags_and_https_only_immich(
    tmp_path: Path, fakes: tuple[FakeSignalApi, FakeImmich]
) -> None:
    h = Harness(tmp_path, *fakes, insecure=False)
    r = await h.client.get("/setup")
    cookie = r.headers["set-cookie"].lower()
    assert cookie.startswith(f"{COOKIE}=")
    for flag in ("httponly", "samesite=strict", "secure", "max-age=43200", "path=/"):
        assert flag in cookie
    assert r.headers["strict-transport-security"].startswith("max-age=")
    assert "frame-ancestors 'none'" in r.headers["content-security-policy"]

    csrf = csrf_of(r.text)
    assert h.immich.url.startswith("http://")
    r = await h.client.post("/setup", data=h.setup_form(csrf))
    assert r.status_code == 400
    assert "must start with https://" in r.text
    assert h.immich.requests == []  # rejected before any request
    assert h.store.get_setting(Setting.IMMICH_URL) is None
    await h.aclose()


def test_immich_url_rule() -> None:
    assert _immich_url_error("https://immich.example", False) == ""
    assert _immich_url_error("HTTPS://immich.example/api", False) == ""
    assert "https://" in _immich_url_error("http://immich.example", False)
    assert _immich_url_error("http://immich.example", True) == ""
    for bad in ("immich.example", "ftp://immich.example", "https://", "javascript:alert(1)"):
        assert _immich_url_error(bad, True), bad
        assert _immich_url_error(bad, False), bad


async def test_cookie_and_header_flags_insecure(
    tmp_path: Path, fakes: tuple[FakeSignalApi, FakeImmich]
) -> None:
    h = Harness(tmp_path, *fakes, insecure=True)
    r = await h.client.get("/setup")
    cookie = r.headers["set-cookie"].lower()
    assert "httponly" in cookie
    assert "samesite=strict" in cookie
    assert "secure" not in cookie
    assert "strict-transport-security" not in r.headers
    await h.setup()  # works over plain HTTP in this mode
    assert (await h.client.get("/status")).status_code == 200
    await h.aclose()


async def test_tampered_or_expired_session_is_anonymous(admin: Harness) -> None:
    h = admin
    value = h.client.cookies[COOKIE]
    h.client.cookies.set(COOKIE, value[:-2] + "xx", domain="sma.test")
    assert (await h.client.get("/status")).headers["location"] == "/login"
    session = h.web.sessions.load(None)
    session.admin_until = 1  # logged in long ago
    h.client.cookies.set(COOKIE, h.web.sessions.dump(session), domain="sma.test")
    assert (await h.client.get("/status")).headers["location"] == "/login"


# -- status, Immich settings, bot profile --------------------------------------------


async def test_status_page(admin: Harness) -> None:
    h = admin
    h.store.record_envelope(now=1766226755654)
    r = await h.client.get("/status")
    assert r.status_code == 200
    assert "registered" in r.text
    assert "reachable" in r.text
    assert "healthy" in r.text
    assert "2025-12-20 10:32 UTC" in r.text
    assert h.signal.calls("GET", "/v1/accounts")

    h.signal.accounts = []
    r = await h.client.get("/status")
    assert "not registered in signal-api" in r.text


async def test_profile_name_and_username(admin: Harness) -> None:
    h = admin
    r = await h.post("/profile/name", {"profile_name": "Family Archive"})
    assert r.headers["location"] == "/status"
    assert ("PUT", f"/v1/profiles/{ACI}", {"name": "Family Archive"}) in h.signal.requests
    assert h.store.get_setting(Setting.PROFILE_NAME) == "Family Archive"

    r = await h.post("/profile/username", {"username": "archive.42"})
    assert r.headers["location"] == "/status"
    path = f"/v1/accounts/{ACI}/username"
    assert ("POST", path, {"username": "archive.42"}) in h.signal.requests
    assert h.store.get_setting(Setting.USERNAME) == "archive.42"
    assert h.store.get_setting(Setting.USERNAME_LINK) == "https://signal.me/#eu/x"
    page = (await h.client.get("/status")).text
    assert "Username claimed" in page
    assert "https://signal.me/#eu/x" in page
    assert 'value="Family Archive"' in page
    assert 'value="archive.42"' in page
    log = h.store.audit_log()
    assert (log[0].action, log[0].detail) == ("username", "archive.42 link=https://signal.me/#eu/x")
    assert (log[1].action, log[1].detail) == ("profile_name", "Family Archive")


async def test_username_failure_keeps_stored_values(admin: Harness) -> None:
    h = admin
    h.signal.fail_status[f"/v1/accounts/{ACI}/username"] = 409
    await h.post("/profile/username", {"username": "taken.01"})
    assert h.store.get_setting(Setting.USERNAME) is None
    assert "HTTP 409" in (await h.client.get("/status")).text
    assert "username" not in h.audit_actions()


async def test_change_immich_settings(admin: Harness) -> None:
    h = admin
    h.service._settings_changed.clear()
    await h.post("/settings/immich", {"immich_url": h.immich.url, "immich_key": "bad"})
    assert h.store.get_setting(Setting.IMMICH_KEY) == KEY  # failed test: not saved
    assert not h.service._settings_changed.is_set()

    await h.post("/settings/immich", {"immich_url": "ftp://immich.example", "immich_key": ""})
    assert h.store.get_setting(Setting.IMMICH_URL) == h.immich.url  # bad scheme: not saved
    assert "must start with https:// or http://" in (await h.client.get("/status")).text

    h.store.set_setting(Setting.IMMICH_USER_ID, "learned-for-the-old-url")
    new_url = h.immich.url + "/api"
    await h.post("/settings/immich", {"immich_url": new_url, "immich_key": ""})
    assert h.store.get_setting(Setting.IMMICH_USER_ID) is None  # maybe another user now
    assert h.store.get_setting(Setting.IMMICH_URL) == new_url
    assert h.store.get_setting(Setting.IMMICH_KEY) == KEY  # blank keeps the key
    assert h.service._settings_changed.is_set()  # the service restarts its workers
    assert h.store.audit_log()[0].detail == f"url={new_url} key=unchanged"


# -- inbox and groups -------------------------------------------------------------


async def test_refresh_and_approve_with_new_album(admin: Harness) -> None:
    h = admin
    assert "No groups waiting" in (await h.client.get("/inbox")).text
    syncs = len(h.signal.calls("GET", "/v1/groups/"))
    r = await h.post("/inbox/refresh", {}, page="/inbox")
    assert r.headers["location"] == "/inbox"
    assert len(h.signal.calls("GET", "/v1/groups/")) == syncs + 1
    page = (await h.client.get("/inbox")).text
    assert "Family" in page
    assert f'value="{NEW_ALBUM}" selected' in page  # default: a new album

    await h.post("/groups/approve", {"group_id": GID, "album": NEW_ALBUM}, page="/inbox")
    group = h.store.group(GID)
    assert group is not None
    assert group.state is GroupState.ACTIVE
    assert group.album_id is not None
    assert h.immich.albums[group.album_id].name == "Family"
    assert h.signal.calls("POST", "/v1/groups/") == []  # needs_review: already a member
    assert h.audit_actions()[0] == "approve"


async def test_approve_only_writable_albums(admin: Harness) -> None:
    h = admin
    mine = h.immich.add_album("Mine", role="editor")
    viewer = h.immich.add_album("Read only", role="viewer")
    await h.post("/inbox/refresh", {}, page="/inbox")
    page = (await h.client.get("/inbox")).text
    assert "Mine" in page
    assert "Read only" not in page
    await h.post("/groups/approve", {"group_id": GID, "album": viewer}, page="/inbox")
    group = h.store.group(GID)
    assert group is not None
    assert group.state is GroupState.NEEDS_REVIEW
    assert "Not done" in (await h.client.get("/inbox")).text
    await h.post("/groups/approve", {"group_id": GID, "album": mine}, page="/inbox")
    group = h.store.group(GID)
    assert group is not None
    assert (group.state, group.album_id) == (GroupState.ACTIVE, mine)


async def test_family_viewer_on_every_album(admin: Harness) -> None:
    """SMA's own album shared with Alice as viewer, and Alice's albums: Alice is
    in every album, so "me" comes from the album SMA created (stored once)."""
    h = admin
    alices = h.immich.add_album("Alice editable", role="editor")  # OTHER owns, ME edits
    h.immich.add_album("Alice view only", role="viewer")
    await h.post("/inbox/refresh", {}, page="/inbox")
    page = (await h.client.get("/inbox")).text
    assert "doesn't know its own Immich user yet" in page  # the fallback, said so
    assert "Alice editable" in page
    assert "Alice view only" not in page

    await h.post("/groups/approve", {"group_id": GID, "album": NEW_ALBUM}, page="/inbox")
    group = h.store.group(GID)
    assert group is not None
    assert group.album_id is not None
    sma_album = group.album_id
    assert h.store.get_setting(Setting.IMMICH_USER_ID) == ME  # owner of the created album
    h.immich.albums[sma_album].users[OTHER] = "viewer"  # shared with Alice in Immich's UI

    await h.post("/groups/leave", {"group_id": GID}, page="/groups")
    assert h.signal.groups is not None
    h.signal.groups[0]["member"] = True  # re-added
    await h.post("/inbox/refresh", {}, page="/inbox")
    page = (await h.client.get("/inbox")).text
    assert "doesn't know its own Immich user" not in page
    assert f'value="{sma_album}" selected' in page  # previous album preselected
    assert "Alice editable" in page
    assert "Alice view only" not in page
    await h.post("/groups/approve", {"group_id": GID, "album": sma_album}, page="/inbox")
    group = h.store.group(GID)
    assert group is not None
    assert (group.state, group.album_id) == (GroupState.ACTIVE, sma_album)
    await h.post("/groups/album", {"group_id": GID, "album": alices}, page="/groups")
    await h.post("/groups/album", {"group_id": GID, "album": sma_album}, page="/groups")
    group = h.store.group(GID)
    assert group is not None
    assert group.album_id == sma_album
    assert "Not done" not in (await h.client.get("/groups")).text


async def test_readded_group_preselects_previous_album_and_invited_joins(admin: Harness) -> None:
    h = admin
    album = h.immich.add_album("Family album")
    assert h.signal.groups is not None
    h.signal.groups.append(rest_group("SW52", "Invited", member=False))
    await h.post("/inbox/refresh", {}, page="/inbox")
    await h.post("/groups/approve", {"group_id": GID, "album": album}, page="/inbox")
    await h.post("/groups/leave", {"group_id": GID}, page="/groups")
    h.signal.groups[0]["member"] = True  # re-added
    await h.post("/inbox/refresh", {}, page="/inbox")
    page = (await h.client.get("/inbox")).text
    assert f'value="{album}" selected' in page

    await h.post("/groups/approve", {"group_id": "group.SW52", "album": album}, page="/inbox")
    assert h.signal.calls("POST", "/v1/groups/")[-1] == f"/v1/groups/{ACI}/group.SW52/join"
    invited = h.store.group("group.SW52")
    assert invited is not None
    assert invited.state is GroupState.ACTIVE


async def test_decline_quits(admin: Harness) -> None:
    h = admin
    await h.post("/inbox/refresh", {}, page="/inbox")
    await h.post("/groups/decline", {"group_id": GID}, page="/inbox")
    assert h.signal.calls("POST", "/v1/groups/") == [f"/v1/groups/{ACI}/{GID}/quit"]
    group = h.store.group(GID)
    assert group is not None
    assert group.state is GroupState.LEFT
    assert h.audit_actions()[0] == "decline"


async def test_groups_page_actions(admin: Harness) -> None:
    h = admin
    first = h.immich.add_album("First")
    second = h.immich.add_album("Second")
    await h.post("/inbox/refresh", {}, page="/inbox")
    await h.post("/groups/approve", {"group_id": GID, "album": first}, page="/inbox")
    h.store.enqueue([NewJob("p1", GID, first, SENDER, 1, "image/jpeg")])
    page = (await h.client.get("/groups")).text
    assert "First" in page
    assert "pending 1" in page

    def state() -> tuple[GroupState, str | None]:
        g = h.store.group(GID)
        assert g is not None
        return g.state, g.album_id

    await h.post("/groups/pause", {"group_id": GID}, page="/groups")
    assert state() == (GroupState.PAUSED, first)
    await h.post("/groups/resume", {"group_id": GID}, page="/groups")
    assert state() == (GroupState.ACTIVE, first)
    await h.post("/groups/album", {"group_id": GID, "album": second}, page="/groups")
    assert state() == (GroupState.ACTIVE, second)
    await h.post("/groups/album", {"group_id": GID, "album": NEW_ALBUM}, page="/groups")
    created = state()[1]
    assert created not in (first, second)
    assert created is not None
    assert h.immich.albums[created].name == "Family"
    await h.post("/groups/leave", {"group_id": GID}, page="/groups")
    assert state()[0] is GroupState.LEFT
    assert h.signal.calls("POST", "/v1/groups/") == [f"/v1/groups/{ACI}/{GID}/quit"]
    assert h.audit_actions()[:6] == [
        "leave",
        "change_album",
        "change_album",
        "resume",
        "pause",
        "approve",
    ]


async def test_invalid_transition_is_reported(admin: Harness) -> None:
    h = admin
    await h.post("/inbox/refresh", {}, page="/inbox")
    await h.post("/groups/resume", {"group_id": GID}, page="/groups")
    assert "Not done" in (await h.client.get("/groups")).text
    await h.post("/groups/pause", {"group_id": "group.nope"}, page="/groups")
    assert "no such group" in (await h.client.get("/groups")).text


def seed_layout(h: Harness) -> None:
    """Four approved groups (active, active, paused with a held job, left) and one
    in review, with jobs in several states; also used to screenshot the layout."""
    t0 = 1766295360000  # 2025-12-21 05:36 UTC
    names = {"UGVyZQ": "Pere", "U01B": "SMA Test", "U2VnYQ": "Segasummasuvila", "U01BMg": "SMA2"}
    review = {"RXhhbXBsZQ": "Example family group"}
    h.store.sync_groups(
        [ObservedGroup(f"group.{i}", i, n, 7, True) for i, n in (names | review).items()], now=t0
    )
    albums = {i: h.immich.add_album(n) for i, n in names.items()}
    albums["U01BMg"] = albums["U01B"]  # SMA2 shared SMA Test's album
    jobs = {"UGVyZQ": "d" * 6, "U01B": "d" * 18 + "ff", "U2VnYQ": "d" * 4 + "h", "U01BMg": "ddd"}
    for n, (i, kinds) in enumerate(jobs.items()):
        gid = f"group.{i}"
        h.store.transition_group(gid, GroupState.ACTIVE, album_id=albums[i], now=t0)
        for k, kind in enumerate(kinds):
            h.store.enqueue([NewJob(f"{i}-{k}", gid, albums[i], SENDER, k, "image/jpeg")])
            (job,) = [j for j in h.store.jobs([JobState.PENDING]) if j.attachment_id == f"{i}-{k}"]
            if kind == "d":
                h.store.mark_done(job.id, f"asset-{i}-{k}", now=t0 + n * 3_600_000)
            elif kind == "f":
                h.store.mark_failed(job.id, "unsupported file")
                h.store.dismiss_job(job.id)
            else:
                h.store.mark_held(job.id, "album gone")
    h.store.transition_group("group.U2VnYQ", GroupState.PAUSED)
    h.store.transition_group("group.U01BMg", GroupState.LEFT)


def rows(page: str) -> dict[str, str]:
    """Table row HTML by its first cell (the group name)."""
    return {
        m.group(1): m.group(0) for m in re.finditer(r"<tr>\s*<td>([^<]+)</td>.*?</tr>", page, re.S)
    }


async def test_groups_layout_controls_per_state(admin: Harness) -> None:
    h = admin
    seed_layout(h)
    page = (await h.client.get("/groups")).text
    r = rows(page)
    assert set(r) == {"Pere", "SMA Test", "Segasummasuvila", "SMA2"}
    for name in ("Pere", "SMA Test"):
        assert "/groups/pause" in r[name]
        assert "/groups/resume" not in r[name]
    assert "/groups/resume" in r["Segasummasuvila"]
    assert "/groups/pause" not in r["Segasummasuvila"]
    for name in ("Pere", "SMA Test", "Segasummasuvila"):
        assert 'action="/groups/album"' in r[name]
        assert "/groups/leave" in r[name]
    assert 'class="bad">album unavailable' in r["Segasummasuvila"]
    left = r["SMA2"]
    assert "<form" not in left
    assert "SMA Test" in left  # album name as plain text
    assert '<span class="badge done">done 18</span>' in r["SMA Test"]
    assert '<span class="badge dismissed">dismissed 2</span>' in r["SMA Test"]
    assert '<span class="badge held">held 1</span>' in r["Segasummasuvila"]
    assert "Last upload (UTC)" in page
    assert '<td class="nowrap">2025-12-21 05:36</td>' in r["Pere"]
    assert " UTC</td>" not in page


async def test_inbox_layout_controls(admin: Harness) -> None:
    h = admin
    seed_layout(h)
    page = (await h.client.get("/inbox")).text
    r = rows(page)
    assert set(r) == {"Example family group"}
    row = r["Example family group"]
    assert 'action="/groups/approve"' in row
    assert ">Approve</button>" in row
    assert 'action="/groups/decline"' in row
    assert ">Decline</button>" in row
    assert '<button class="secondary">Refresh</button>' in page
    assert "First seen (UTC)" in page
    assert '<td class="nowrap">2025-12-21 05:36</td>' in row
    assert " UTC</td>" not in page


# -- activity -----------------------------------------------------------------------


async def test_activity_retry_wakes_uploader(admin: Harness) -> None:
    h = admin
    await h.post("/inbox/refresh", {}, page="/inbox")
    album = h.immich.add_album("A")
    await h.post("/groups/approve", {"group_id": GID, "album": album}, page="/inbox")
    h.store.enqueue([NewJob("p1", GID, album, SENDER, 1, "image/jpeg")])
    (job,) = h.store.jobs([JobState.PENDING])
    h.store.mark_failed(job.id, "attachment no longer available in signal-api")
    page = (await h.client.get("/activity")).text
    assert "attachment no longer available" in page

    uploader = h.service.uploader
    assert uploader is not None
    assert not uploader._wake.is_set()
    await h.post("/jobs/retry", {"job_id": str(job.id)}, page="/activity")
    retried = h.store.job(job.id)
    assert retried is not None
    assert retried.state is JobState.PENDING
    assert uploader._wake.is_set()
    assert h.store.audit_log()[0].detail == f"job {job.id}"

    await h.post("/jobs/retry", {"job_id": str(job.id)}, page="/activity")  # not failed now
    assert "Not done" in (await h.client.get("/activity")).text


async def test_activity_attention_is_held_and_failed_trashed_is_final(admin: Harness) -> None:
    h = admin
    await h.post("/inbox/refresh", {}, page="/inbox")
    album = h.immich.add_album("A")
    await h.post("/groups/approve", {"group_id": GID, "album": album}, page="/inbox")
    h.store.enqueue([NewJob(a, GID, album, SENDER, 1, "image/jpeg") for a in ("h1", "f1", "t1")])
    jobs = {j.attachment_id: j for j in h.store.jobs([JobState.PENDING])}
    h.store.mark_held(jobs["h1"].id, "album unavailable: 400")
    h.store.mark_failed(jobs["f1"].id, "415 unsupported")
    h.store.mark_trashed(jobs["t1"].id)

    page = (await h.client.get("/activity")).text
    attention, rest = page.split("<h2>Needs attention</h2>")[1].split("<h2>Recent activity</h2>")
    recent = rest.split("<h2>Orphaned attachments</h2>")[0]
    assert "<code>h1</code>" in attention
    assert "<code>f1</code>" in attention
    assert "<code>t1</code>" not in attention
    assert attention.count("<button>Retry</button>") == 2
    assert "skipped: earlier copy is in Immich trash" in recent
    assert "<button" not in recent

    t1 = jobs["t1"].id
    await h.post("/jobs/retry", {"job_id": str(t1)}, page="/activity")
    assert "is trashed: final" in (await h.client.get("/activity")).text
    job = h.store.job(t1)
    assert job is not None
    assert job.state is JobState.TRASHED
    assert all(a.action != "retry" for a in h.store.audit_log())


async def test_activity_dismiss_failed(admin: Harness) -> None:
    h = admin
    await h.post("/inbox/refresh", {}, page="/inbox")
    album = h.immich.add_album("A")
    await h.post("/groups/approve", {"group_id": GID, "album": album}, page="/inbox")
    h.store.enqueue([NewJob(a, GID, album, SENDER, 1, "image/jpeg") for a in ("h1", "f1")])
    jobs = {j.attachment_id: j.id for j in h.store.jobs([JobState.PENDING])}
    h.store.mark_held(jobs["h1"], "album unavailable: 400")
    h.store.mark_failed(jobs["f1"], "415 unsupported")
    attention = (await h.client.get("/activity")).text.split("<h2>Recent activity</h2>")[0]
    assert attention.count("<button>Dismiss</button>") == 1  # failed only, not held

    await h.post("/jobs/dismiss", {"job_id": str(jobs["h1"])}, page="/activity")
    assert "is not failed" in (await h.client.get("/activity")).text
    held = h.store.job(jobs["h1"])
    assert held is not None
    assert held.state is JobState.HELD

    r = await h.client.post("/jobs/dismiss", data={"job_id": str(jobs["f1"]), "csrf": "forged"})
    assert r.status_code == 403
    failed = h.store.job(jobs["f1"])
    assert failed is not None
    assert failed.state is JobState.FAILED

    await h.post("/jobs/dismiss", {"job_id": str(jobs["f1"])}, page="/activity")
    job = h.store.job(jobs["f1"])
    assert job is not None
    assert job.state is JobState.DISMISSED
    entry = h.store.audit_log()[0]
    assert (entry.action, entry.detail) == ("dismiss", f"job {jobs['f1']}")
    page = (await h.client.get("/activity")).text
    attention, rest = page.split("<h2>Needs attention</h2>")[1].split("<h2>Recent activity</h2>")
    recent = rest.split("<h2>Orphaned attachments</h2>")[0]
    assert "<code>f1</code>" not in attention
    assert "dismissed: 415 unsupported" in recent
    assert "<button" not in recent


async def test_activity_orphans_delete(admin: Harness) -> None:
    h = admin
    assert h.signal.blobs is not None
    h.signal.blobs["orphan1"] = b"x"
    page = (await h.client.get("/activity")).text
    assert "orphan1" in page
    await h.post("/orphans/delete", {"attachment_id": "orphan1"}, page="/activity")
    assert h.signal.deleted == ["orphan1"]
    assert "orphan1" not in h.signal.blobs
    assert (h.store.audit_log()[0].action, h.store.audit_log()[0].detail) == (
        "delete_orphan",
        "orphan1",
    )
    assert "None." in (await h.client.get("/activity")).text


async def test_pages_need_login(h: Harness) -> None:
    await h.setup()
    anon = h.new_client()
    for path in ("/status", "/inbox", "/groups", "/activity"):
        r = await anon.get(path)
        assert (r.status_code, r.headers["location"]) == (303, "/login"), path
        assert (await h.client.get(path)).status_code == 200, path
    csrf = csrf_of((await anon.get("/login")).text)
    r = await anon.post("/jobs/retry", data={"csrf": csrf, "job_id": "1"})
    assert r.headers["location"] == "/login"
    r = await anon.post("/jobs/dismiss", data={"csrf": csrf, "job_id": "1"})
    assert r.headers["location"] == "/login"
    await anon.aclose()
