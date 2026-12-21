"""Admin sessions: a signed cookie holding the CSRF token and the login expiry.

- The cookie is signed with ``itsdangerous`` using the session key from
  SQLite settings (generated on first start). It is ``HttpOnly``,
  ``SameSite=Strict``, lasts 12 h and is ``Secure`` unless ``SMA_INSECURE_HTTP``.
- Every visitor gets a session (with a CSRF token) on first request, so the
  login and setup forms carry a CSRF token too. Logging in rotates it.
- A login lasts 12 h from the login itself (``admin_until``); re-signing the
  cookie (e.g. for a flash message) doesn't extend it.
"""

import hashlib
import hmac
import secrets
from dataclasses import dataclass, field

from argon2 import PasswordHasher
from argon2.exceptions import InvalidHashError, VerificationError
from itsdangerous import BadSignature, URLSafeTimedSerializer

from sma.store import now_ms

COOKIE = "sma_session"
TTL_S = 12 * 3600
MIN_PASSWORD_LEN = 12

_hasher = PasswordHasher()


def hash_password(password: str) -> str:
    return _hasher.hash(password)


def verify_password(stored_hash: str, password: str) -> bool:
    try:
        return _hasher.verify(stored_hash, password)
    except VerificationError, InvalidHashError:
        return False


def new_token() -> str:
    return secrets.token_urlsafe(32)


def hash_token(token: str) -> str:
    """The setup token as stored in SQLite (it's 256 random bits: sha256 suffices)."""
    return hashlib.sha256(token.encode()).hexdigest()


def tokens_equal(a: str, b: str) -> bool:
    return hmac.compare_digest(a.encode(), b.encode())


@dataclass(slots=True)
class Session:
    csrf: str = field(default_factory=new_token)
    admin_until: int = 0  # Unix ms; 0 = not logged in
    flash: str = ""
    flash_error: bool = False
    changed: bool = True  # new sessions must be sent to the browser

    @property
    def is_admin(self) -> bool:
        return self.admin_until > now_ms()

    def login(self) -> None:
        """A fresh CSRF token and 12 h of admin access."""
        self.csrf = new_token()
        self.admin_until = now_ms() + TTL_S * 1000
        self.changed = True

    def logout(self) -> None:
        self.csrf = new_token()
        self.admin_until = 0
        self.changed = True

    def set_flash(self, message: str, *, error: bool = False) -> None:
        self.flash, self.flash_error, self.changed = message, error, True

    def pop_flash(self) -> tuple[str, bool]:
        msg, error = self.flash, self.flash_error
        if msg:
            self.set_flash("")
        return msg, error


class Sessions:
    def __init__(self, key: str) -> None:
        self._serializer = URLSafeTimedSerializer(key, salt="sma.session")

    def load(self, cookie: str | None) -> Session:
        """The session from the cookie, or a new one if absent, tampered or expired."""
        if cookie:
            try:
                d = self._serializer.loads(cookie, max_age=TTL_S)
                return Session(
                    csrf=str(d["csrf"]),
                    admin_until=int(d["admin_until"]),
                    flash=str(d.get("flash", "")),
                    flash_error=bool(d.get("flash_error", False)),
                    changed=False,
                )
            except BadSignature, KeyError, TypeError, ValueError:
                pass
        return Session()

    def dump(self, s: Session) -> str:
        d = {"csrf": s.csrf, "admin_until": s.admin_until}
        if s.flash:
            d |= {"flash": s.flash, "flash_error": s.flash_error}
        return self._serializer.dumps(d)
