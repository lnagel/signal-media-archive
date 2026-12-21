"""The admin UI: Setup, Login, Status (+ bot profile), Inbox, Groups, Activity.

Server-rendered with Jinja; every action is a plain HTML form POST that
redirects back with a flash message (POST/redirect/GET). There is no
JavaScript, so HTMX isn't needed. Every POST carries the session's CSRF token.

Admin actions go through ``Groups`` (album create, join, quit, then one short
DB transaction), the ``Store`` and ``SignalClient``; every one is written to
the audit log.
"""

import asyncio
import datetime as dt
import logging
from collections.abc import Awaitable, Callable
from pathlib import Path
from typing import TYPE_CHECKING, Any
from urllib.parse import urlsplit

from fastapi import FastAPI, Request
from fastapi.responses import HTMLResponse, RedirectResponse, Response
from fastapi.staticfiles import StaticFiles
from fastapi.templating import Jinja2Templates
from starlette.datastructures import FormData

from sma.aci import normalize_aci
from sma.groups import Groups
from sma.health import problems
from sma.immich_client import Album, ImmichClient, key_user_id, writable_albums
from sma.orphans import delete_orphan, list_orphans
from sma.store import Group, GroupState, InvalidTransition, JobState, Setting, Store
from sma.trace import NO_TRACE
from sma.uploader import describe_error
from sma.web.session import (
    COOKIE,
    MIN_PASSWORD_LEN,
    TTL_S,
    Session,
    Sessions,
    hash_password,
    hash_token,
    new_token,
    tokens_equal,
    verify_password,
)

if TYPE_CHECKING:
    from sma.service import Service

log = logging.getLogger(__name__)

HERE = Path(__file__).parent
CHECK_TIMEOUT_S = 5.0  # network checks while rendering a page
NEW_ALBUM = "__new__"
ACTOR = "admin"
SECURITY_HEADERS = {
    "Content-Security-Policy": "default-src 'self'; form-action 'self'; frame-ancestors 'none'",
    "X-Content-Type-Options": "nosniff",
    "X-Frame-Options": "DENY",
    "Referrer-Policy": "no-referrer",
    "Cache-Control": "no-store",
}
HSTS = "max-age=31536000; includeSubDomains"

templates = Jinja2Templates(directory=HERE / "templates")


def _fmt_time(ms: int | None, suffix: bool = True) -> str:
    """UTC minute; ``suffix=False`` drops " UTC" where the column header says it."""
    if ms is None:
        return "never"
    fmt = "%Y-%m-%d %H:%M UTC" if suffix else "%Y-%m-%d %H:%M"
    return dt.datetime.fromtimestamp(ms / 1000, tz=dt.UTC).strftime(fmt)


templates.env.filters["time"] = _fmt_time


def issue_setup_token(store: Store) -> str:
    """A new one-time setup token; only its hash is stored (replacing any older one)."""
    token = new_token()
    store.set_setting(Setting.SETUP_TOKEN_HASH, hash_token(token))
    return token


class Web:
    """State of the web task: the service and sessions.

    Whether setup is needed is read from SQLite on every request (no admin
    password hash), so ``python -m sma reset-password`` in another process
    takes effect without a restart.
    """

    def __init__(self, service: Service) -> None:
        self.service = service
        store = service.store
        key = store.get_setting(Setting.SESSION_KEY)
        if key is None:
            key = new_token()
            store.set_setting(Setting.SESSION_KEY, key)
        self.sessions = Sessions(key)
        self.setup_token: str | None = None  # the token this process logged, if any
        if store.get_setting(Setting.ADMIN_PASSWORD_HASH) is None:
            self.setup_token = issue_setup_token(store)
            log.warning(
                "setup: one-time setup token (enter it in the web UI): %s",
                self.setup_token,
                extra=NO_TRACE,  # stderr only, never in the debug trace
            )


class Redirect(Exception):
    def __init__(self, url: str) -> None:
        self.url = url


class CsrfFailed(Exception):
    pass


# -- helpers -----------------------------------------------------------------


def _web(request: Request) -> Web:
    return request.app.state.web


def _session(request: Request) -> Session:
    return request.state.session


def _field(form: FormData, name: str, *, strip: bool = True) -> str:
    v = form.get(name)
    if not isinstance(v, str):
        return ""
    return v.strip() if strip else v


def _render(request: Request, name: str, status: int = 200, **ctx: Any) -> HTMLResponse:
    s = _session(request)
    flash, flash_error = s.pop_flash()
    base = {"csrf": s.csrf, "admin": s.is_admin, "flash": flash, "flash_error": flash_error}
    return templates.TemplateResponse(request, name, base | ctx, status_code=status)


def _back(request: Request, url: str, message: str, *, error: bool = False) -> RedirectResponse:
    _session(request).set_flash(message, error=error)
    return RedirectResponse(url, status_code=303)


def _needs_setup(web: Web) -> bool:
    """No admin password: first run, or after ``python -m sma reset-password``."""
    return web.service.store.get_setting(Setting.ADMIN_PASSWORD_HASH) is None


def _require_admin(request: Request) -> Web:
    web = _web(request)
    if _needs_setup(web):
        raise Redirect("/setup")
    if not _session(request).is_admin:
        raise Redirect("/login")
    return web


async def _form(request: Request) -> FormData:
    form = await request.form()
    if not tokens_equal(_field(form, "csrf"), _session(request).csrf):
        raise CsrfFailed
    return form


async def _admin_form(request: Request) -> tuple[Web, FormData]:
    web = _require_admin(request)
    return web, await _form(request)


async def _check[T](call: Awaitable[T]) -> tuple[T | None, str]:
    """A network check for a page: (result, "") or (None, error)."""
    try:
        async with asyncio.timeout(CHECK_TIMEOUT_S):
            return await call, ""
    except Exception as e:
        return None, describe_error(e)


async def _act(
    request: Request, back: str, ok: str, action: Callable[[], Awaitable[object]]
) -> RedirectResponse:
    """Run an admin action; flash ``ok`` or the error, redirect to ``back``."""
    try:
        await action()
    except (KeyError, ValueError, InvalidTransition) as e:
        return _back(request, back, f"Not done: {e}", error=True)
    except Exception as e:
        log.exception("web: action failed")
        return _back(request, back, f"Failed: {describe_error(e)}", error=True)
    return _back(request, back, ok)


def _groups(web: Web) -> Groups:
    if web.service.groups is None:
        raise ValueError("the service isn't running yet (setup incomplete or restarting)")
    return web.service.groups


def _bot_aci(web: Web) -> str:
    aci = web.service.store.get_setting(Setting.BOT_ACI)
    if aci is None:
        raise ValueError("no bot ACI configured")
    return aci


async def _albums(web: Web) -> list[Album]:
    if web.service.immich is None:
        raise ValueError("Immich isn't connected yet")
    return await web.service.immich.albums()


def _writable(web: Web, albums: list[Album]) -> tuple[list[Album], bool]:
    """The picker's albums, and whether SMA knows its Immich user (else the safe fallback).

    Keeps ``Setting.IMMICH_USER_ID`` in step with what ``albums`` show.
    """
    store = web.service.store
    known = store.get_setting(Setting.IMMICH_USER_ID)
    me = key_user_id(albums, known)
    if me != known:
        if me is None:
            store.delete_setting(Setting.IMMICH_USER_ID)  # no longer in every album: stale
        else:
            store.set_setting(Setting.IMMICH_USER_ID, me)
    return writable_albums(albums, me), me is not None


def _immich_url_error(url: str, insecure_http: bool) -> str:
    """Why ``url`` is no acceptable Immich URL, or "" if it is.

    Only ``https://`` (I7); ``http://`` too with ``SMA_INSECURE_HTTP``.
    """
    parts = urlsplit(url)
    allowed = ("https", "http") if insecure_http else ("https",)
    if parts.scheme.lower() not in allowed or not parts.hostname:
        if insecure_http:
            return "The Immich URL must start with https:// or http://."
        return "The Immich URL must start with https:// (http:// only with SMA_INSECURE_HTTP)."
    return ""


async def _test_immich(url: str, key: str) -> str:
    """``GET /api/albums`` with the given URL and key: "" if fine, else the error."""
    client = ImmichClient(url, key)
    try:
        _, error = await _check(client.albums())
    finally:
        await client.aclose()
    return error


async def _album_choice(web: Web, form: FormData, group: Group) -> tuple[str | None, str | None]:
    """The picker's (album_id, new_album_name). Only owner/editor albums are accepted."""
    choice = _field(form, "album")
    if choice == NEW_ALBUM:
        return None, group.name or "Signal group"
    if choice not in {a.id for a in _writable(web, await _albums(web))[0]}:
        raise ValueError("pick an album signal-archive can add photos to")
    return choice, None


def _group_or_404(web: Web, form: FormData) -> Group:
    group = web.service.store.group(_field(form, "group_id"))
    if group is None:
        raise KeyError("no such group")
    return group


# -- app ---------------------------------------------------------------------


def create_app(service: Service) -> FastAPI:
    app = FastAPI(docs_url=None, redoc_url=None, openapi_url=None)
    app.state.web = Web(service)
    insecure = service.cfg.insecure_http
    app.mount("/static", StaticFiles(directory=HERE / "static"), name="static")

    @app.middleware("http")
    async def session_and_headers(
        request: Request, call_next: Callable[[Request], Awaitable[Response]]
    ) -> Response:
        web = _web(request)
        request.state.session = web.sessions.load(request.cookies.get(COOKIE))
        response = await call_next(request)
        s = _session(request)
        if s.changed:
            response.set_cookie(
                COOKIE,
                web.sessions.dump(s),
                max_age=TTL_S,
                path="/",
                httponly=True,
                samesite="strict",
                secure=not insecure,
            )
        response.headers.update(SECURITY_HEADERS)
        if not insecure:
            response.headers["Strict-Transport-Security"] = HSTS
        return response

    @app.exception_handler(Redirect)
    async def on_redirect(request: Request, exc: Redirect) -> Response:
        return RedirectResponse(exc.url, status_code=303)

    @app.exception_handler(CsrfFailed)
    async def on_csrf(request: Request, exc: CsrfFailed) -> Response:
        return HTMLResponse("CSRF token missing or invalid. Reload the page.", status_code=403)

    _setup_routes(app)
    _status_routes(app)
    _group_routes(app)
    _activity_routes(app)
    return app


# -- setup and login -----------------------------------------------------------


def _setup_routes(app: FastAPI) -> None:
    @app.get("/")
    async def index() -> Response:
        return RedirectResponse("/status", status_code=303)

    @app.get("/setup")
    async def setup_page(request: Request) -> Response:
        web = _web(request)
        if not _needs_setup(web):
            return RedirectResponse("/login", status_code=303)
        return _render(request, "setup.html", values={}, reset=web.service.store.setup_complete())

    @app.post("/setup")
    async def setup(request: Request) -> Response:
        web = _web(request)
        form = await _form(request)
        if not _needs_setup(web):
            return RedirectResponse("/login", status_code=303)
        store = web.service.store
        reset = store.setup_complete()  # only the password is missing
        values = {k: _field(form, k) for k in ("immich_url", "bot_aci")}

        def fail(error: str, status: int = 400) -> Response:
            return _render(request, "setup.html", status, error=error, values=values, reset=reset)

        def locked() -> Response:
            return fail("Too many failed attempts. Try again in 15 minutes.", 429)

        def wrong_token() -> Response:
            now_locked = store.record_login_failure()
            store.audit("anonymous", "setup_failed", f"wrong setup token from {_client(request)}")
            return locked() if now_locked else fail("Wrong setup token.", 403)

        if store.login_locked():
            return locked()
        token_hash = hash_token(_field(form, "token"))
        if not tokens_equal(token_hash, store.get_setting(Setting.SETUP_TOKEN_HASH) or ""):
            return wrong_token()
        password = _field(form, "password", strip=False)
        if len(password) < MIN_PASSWORD_LEN:
            return fail(f"The password needs at least {MIN_PASSWORD_LEN} characters.")
        if password != _field(form, "password_confirm", strip=False):
            return fail("The passwords don't match.")
        password_hash = {Setting.ADMIN_PASSWORD_HASH: hash_password(password)}

        if reset:  # every other setting stays as it is; the workers keep running
            if not store.use_setup_token(token_hash, password_hash):
                return wrong_token()
            store.reset_login_failures()
            store.audit(ACTOR, "password_set", f"from {_client(request)}")
            web.setup_token = None
            _session(request).login()
            log.info("setup: new admin password set")
            return _back(request, "/status", "New admin password set.")

        try:
            aci = normalize_aci(values["bot_aci"])
        except ValueError:
            return fail("The bot ACI must be a UUID (dashed or 32 hex characters).")
        url, key = values["immich_url"], _field(form, "immich_key")
        if not url or not key:
            return fail("Immich URL and API key are required.")
        if error := _immich_url_error(url, web.service.cfg.insecure_http):
            return fail(error)
        if error := await _test_immich(url, key):
            return fail(f"Immich test (GET /api/albums) failed: {error}")

        settings = {Setting.IMMICH_URL: url, Setting.IMMICH_KEY: key, Setting.BOT_ACI: aci}
        if not store.use_setup_token(token_hash, settings | password_hash):
            return wrong_token()
        store.reset_login_failures()
        store.audit(ACTOR, "setup", f"immich_url={url} bot_aci={aci}")
        web.setup_token = None
        _session(request).login()
        web.service.settings_changed()
        log.info("setup: complete")
        return _back(request, "/status", "Setup complete. Set the bot's profile name and username.")

    @app.get("/login")
    async def login_page(request: Request) -> Response:
        web = _web(request)
        if _needs_setup(web):
            return RedirectResponse("/setup", status_code=303)
        if _session(request).is_admin:
            return RedirectResponse("/status", status_code=303)
        return _render(request, "login.html", locked=web.service.store.login_locked())

    @app.post("/login")
    async def login(request: Request) -> Response:
        web = _web(request)
        form = await _form(request)
        store = web.service.store
        stored = store.get_setting(Setting.ADMIN_PASSWORD_HASH)
        if stored is None:
            return RedirectResponse("/setup", status_code=303)
        if store.login_locked():
            return _render(request, "login.html", 429, locked=True)
        if not verify_password(stored, _field(form, "password", strip=False)):
            locked = store.record_login_failure()
            store.audit("anonymous", "login_failed", f"from {_client(request)}")
            if locked:
                return _render(request, "login.html", 429, locked=True)
            return _render(request, "login.html", 401, locked=False, error="Wrong password.")
        store.reset_login_failures()
        store.audit(ACTOR, "login", f"from {_client(request)}")
        _session(request).login()
        return RedirectResponse("/status", status_code=303)

    @app.post("/logout")
    async def logout(request: Request) -> Response:
        await _admin_form(request)
        _session(request).logout()
        return RedirectResponse("/login", status_code=303)


def _client(request: Request) -> str:
    return request.client.host if request.client else "unknown"


# -- status, Immich settings, bot profile --------------------------------------


def _status_routes(app: FastAPI) -> None:
    @app.get("/status")
    async def status(request: Request) -> Response:
        web = _require_admin(request)
        service, store = web.service, web.service.store
        aci = store.get_setting(Setting.BOT_ACI)
        accounts, account_error = await _check(service.signal.accounts())
        registered = None if accounts is None else any(a.aci.lower() == aci for a in accounts)
        immich_ok, immich_error = (None, "not connected (setup incomplete or restarting)")
        if service.immich is not None:
            albums, immich_error = await _check(service.immich.albums())
            immich_ok = albums is not None
        found, health_error = await _check(problems(store, service.signal))
        return _render(
            request,
            "status.html",
            aci=aci,
            registered=registered,
            account_error=account_error,
            immich_url=store.get_setting(Setting.IMMICH_URL) or "",
            immich_ok=immich_ok,
            immich_error=immich_error,
            problems=found if found is not None else [f"health check failed: {health_error}"],
            last_envelope_at=store.last_envelope_at(),
            running=service.uploader is not None,
            profile_name=store.get_setting(Setting.PROFILE_NAME) or "",
            username=store.get_setting(Setting.USERNAME) or "",
            username_link=store.get_setting(Setting.USERNAME_LINK) or "",
        )

    @app.post("/settings/immich")
    async def immich_settings(request: Request) -> Response:
        web, form = await _admin_form(request)
        store = web.service.store
        url = _field(form, "immich_url")
        new_key = _field(form, "immich_key")
        key = new_key or store.get_setting(Setting.IMMICH_KEY) or ""
        if not url or not key:
            return _back(request, "/status", "Immich URL and API key are required.", error=True)
        if error := _immich_url_error(url, web.service.cfg.insecure_http):
            return _back(request, "/status", f"Not saved: {error}", error=True)
        if error := await _test_immich(url, key):
            return _back(request, "/status", f"Not saved: Immich test failed: {error}", error=True)
        if new_key or url != store.get_setting(Setting.IMMICH_URL):
            store.delete_setting(Setting.IMMICH_USER_ID)  # the key may belong to another user
        store.set_setting(Setting.IMMICH_URL, url)
        store.set_setting(Setting.IMMICH_KEY, key)
        detail = f"url={url} key={'changed' if new_key else 'unchanged'}"
        store.audit(ACTOR, "immich_settings", detail)
        web.service.settings_changed()  # the workers restart with the new client
        return _back(request, "/status", "Immich settings saved; workers restarting.")

    @app.post("/profile/name")
    async def profile_name(request: Request) -> Response:
        web, form = await _admin_form(request)
        name = _field(form, "profile_name")

        async def save() -> None:
            if not name:
                raise ValueError("enter a profile name")
            await web.service.signal.set_profile_name(_bot_aci(web), name)
            web.service.store.set_setting(Setting.PROFILE_NAME, name)
            web.service.store.audit(ACTOR, "profile_name", name)

        return await _act(request, "/status", "Profile name set.", save)

    @app.post("/profile/username")
    async def username(request: Request) -> Response:
        web, form = await _admin_form(request)
        wanted = _field(form, "username")

        async def save() -> None:
            if not wanted:
                raise ValueError("enter a username like name.42")
            result = await web.service.signal.set_username(_bot_aci(web), wanted)
            store = web.service.store
            store.set_setting(Setting.USERNAME, result.username)
            store.set_setting(Setting.USERNAME_LINK, result.username_link)
            store.audit(ACTOR, "username", f"{result.username} link={result.username_link}")

        return await _act(request, "/status", "Username claimed; the invite link is updated.", save)


# -- inbox and groups ------------------------------------------------------------


def _group_routes(app: FastAPI) -> None:
    @app.get("/inbox")
    async def inbox(request: Request) -> Response:
        web = _require_admin(request)
        groups = web.service.store.groups([GroupState.NEEDS_REVIEW, GroupState.INVITED])
        albums, albums_error = await _check(_albums(web))
        writable, user_known = _writable(web, albums or [])
        ids = {a.id for a in writable}
        preselect = {
            g.id: g.previous_album_id if g.previous_album_id in ids else NEW_ALBUM for g in groups
        }
        return _render(
            request,
            "inbox.html",
            groups=groups,
            albums=writable,
            albums_error=albums_error,
            user_unknown=albums is not None and not user_known,
            preselect=preselect,
            new_album=NEW_ALBUM,
        )

    @app.post("/inbox/refresh")
    async def refresh(request: Request) -> Response:
        web, _ = await _admin_form(request)
        return await _act(request, "/inbox", "Groups refreshed.", lambda: _groups(web).sync())

    @app.post("/groups/approve")
    async def approve(request: Request) -> Response:
        web, form = await _admin_form(request)

        async def run() -> None:
            group = _group_or_404(web, form)
            album_id, new_name = await _album_choice(web, form, group)
            await _groups(web).approve(group.id, album_id=album_id, new_album_name=new_name)

        return await _act(request, "/inbox", "Group approved.", run)

    @app.post("/groups/decline")
    async def decline(request: Request) -> Response:
        web, form = await _admin_form(request)

        async def run() -> None:
            await _groups(web).decline(_group_or_404(web, form).id)

        return await _act(request, "/inbox", "Group declined; the bot left it.", run)

    @app.post("/groups/leave")
    async def leave(request: Request) -> Response:
        web, form = await _admin_form(request)

        async def run() -> None:
            await _groups(web).leave(_group_or_404(web, form).id)

        return await _act(request, "/groups", "The bot left the group.", run)

    @app.post("/groups/pause")
    async def pause(request: Request) -> Response:
        web, form = await _admin_form(request)

        async def run() -> None:
            _groups(web).pause(_group_or_404(web, form).id)

        return await _act(request, "/groups", "Group paused.", run)

    @app.post("/groups/resume")
    async def resume(request: Request) -> Response:
        web, form = await _admin_form(request)

        async def run() -> None:
            _groups(web).resume(_group_or_404(web, form).id)

        return await _act(request, "/groups", "Group resumed.", run)

    @app.post("/groups/album")
    async def change_album(request: Request) -> Response:
        web, form = await _admin_form(request)

        async def run() -> None:
            group = _group_or_404(web, form)
            album_id, new_name = await _album_choice(web, form, group)
            await _groups(web).change_album(group.id, album_id=album_id, new_album_name=new_name)

        msg = "Album changed. Retry held jobs on the Activity page."
        return await _act(request, "/groups", msg, run)

    @app.get("/groups")
    async def groups_page(request: Request) -> Response:
        web = _require_admin(request)
        store = web.service.store
        groups = store.groups([GroupState.ACTIVE, GroupState.PAUSED, GroupState.LEFT])
        albums, albums_error = await _check(_albums(web))
        writable, user_known = _writable(web, albums or [])
        return _render(
            request,
            "groups.html",
            groups=groups,
            counts=store.job_counts(),
            album_names={a.id: a.name for a in albums or []},
            albums=writable,
            albums_error=albums_error,
            user_unknown=albums is not None and not user_known,
            new_album=NEW_ALBUM,
        )


# -- activity ----------------------------------------------------------------------


def _activity_routes(app: FastAPI) -> None:
    @app.get("/activity")
    async def activity(request: Request) -> Response:
        web = _require_admin(request)
        store = web.service.store
        orphans, orphans_error = await _check(list_orphans(web.service.signal, store))
        return _render(
            request,
            "activity.html",
            recent=store.jobs([JobState.DONE, JobState.TRASHED, JobState.DISMISSED], limit=50),
            attention=store.jobs([JobState.HELD, JobState.FAILED], limit=200),
            group_names={g.id: g.name for g in store.groups()},
            orphans=orphans or [],
            orphans_error=orphans_error,
            audit=store.audit_log(limit=50),
        )

    @app.post("/jobs/retry")
    async def retry(request: Request) -> Response:
        web, form = await _admin_form(request)

        async def run() -> None:
            job_id = int(_field(form, "job_id"))
            web.service.store.retry_job(job_id)
            web.service.store.audit(ACTOR, "retry", f"job {job_id}")
            if web.service.uploader is not None:
                web.service.uploader.wake()

        return await _act(request, "/activity", "Job queued again.", run)

    @app.post("/jobs/dismiss")
    async def dismiss(request: Request) -> Response:
        web, form = await _admin_form(request)

        async def run() -> None:
            job_id = int(_field(form, "job_id"))
            web.service.store.dismiss_job(job_id)
            web.service.store.audit(ACTOR, "dismiss", f"job {job_id}")

        return await _act(request, "/activity", "Job dismissed.", run)

    @app.post("/orphans/delete")
    async def delete(request: Request) -> Response:
        web, form = await _admin_form(request)
        attachment_id = _field(form, "attachment_id")

        async def run() -> None:
            if not await delete_orphan(web.service.signal, web.service.store, attachment_id):
                raise ValueError(f"{attachment_id} is needed by a job now")
            web.service.store.audit(ACTOR, "delete_orphan", attachment_id)

        return await _act(request, "/activity", "Orphaned attachment deleted.", run)
