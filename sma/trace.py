"""Debug trace (``SMA_TRACE=full|redacted``): one JSONL file per ``serve`` start.

``start()`` opens ``<data_dir>/trace/sma-trace-<UTC start>.jsonl`` (append,
line-buffered: a crash loses nothing), raises the ``sma`` loggers to DEBUG and
adds a handler writing ``log`` lines into the file; the receiver writes every
frame as an ``envelope`` line. Debug lines still go to stderr too. No size cap,
no rotation: that's the operator's.

``redacted`` replaces message texts, names, phone numbers and group names by
placeholders (``redact()``), in envelope lines and in log arguments wrapped in
``Private``; everything ``route()`` decides on stays intact. Records logged
with ``extra=NO_TRACE`` (the setup token) never reach the file.
"""

import hashlib
import json
import logging
import os
import re
import secrets
import threading
from collections.abc import Mapping
from datetime import UTC, datetime
from enum import StrEnum
from pathlib import Path
from typing import IO, Any

NO_TRACE = {"no_trace": True}
"""``log.x(..., extra=NO_TRACE)``: a secret the operator needs on stderr, never in the trace."""


class TraceMode(StrEnum):
    FULL = "full"
    REDACTED = "redacted"


class Private(str):
    """A log argument holding private text (e.g. the Immich description)."""

    __slots__ = ()


# -- redaction (pure) ---------------------------------------------------------------

TEXT_KEYS = frozenset({"message", "text", "caption", "title", "description", "url", "raw"})
NAME_KEYS = frozenset(
    {"sourceName", "name", "profileName", "displayName", "givenName", "familyName", "username"}
)
NUMBER_KEYS = frozenset(
    {
        "source",
        "sourceNumber",
        "number",
        "destination",
        "destinationNumber",
        "account",
        "author",
        "authorNumber",
        "targetAuthor",
        "targetAuthorNumber",
    }
)
_UUID = re.compile(r"[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}")
_PHONE = re.compile(r"\+[0-9][0-9 ()-]{5,}[0-9]")


def text_placeholder(s: str) -> str:
    return f"<text:len={len(s)}>"


def _hash(salt: bytes, s: str) -> str:
    return hashlib.sha256(salt + s.encode()).hexdigest()[:6]


def _redact_value(key: str, value: str, salt: bytes) -> str:
    if key in TEXT_KEYS:
        return text_placeholder(value)
    if key in NAME_KEYS:
        return f"<name:{_hash(salt, value)}>"
    if key == "groupName":
        return f"<group-name:{_hash(salt, value)}>"
    if key == "filename":
        return "<filename>"
    if key in NUMBER_KEYS and not _UUID.fullmatch(value):
        return "<number>"
    if _PHONE.fullmatch(value):  # e.g. shared contacts' phone values
        return "<number>"
    return value


def redact(obj: Any, salt: bytes, key: str = "") -> Any:
    """A copy of a parsed frame with private strings replaced by placeholders.

    The same name maps to the same placeholder for one ``salt`` (one run).
    Non-string values (null, numbers, flags) and every other string are kept.
    """
    if isinstance(obj, Mapping):
        return {k: redact(v, salt, str(k)) for k, v in obj.items()}
    if isinstance(obj, list):
        return [redact(v, salt, key) for v in obj]
    if isinstance(obj, str):
        return _redact_value(key, obj, salt)
    return obj


# -- the trace file -------------------------------------------------------------------


def _iso(ts: float) -> str:
    return datetime.fromtimestamp(ts, UTC).isoformat(timespec="milliseconds").replace("+00:00", "Z")


def file_name(start: datetime) -> str:
    return f"sma-trace-{start.astimezone(UTC):%Y%m%dT%H%M%SZ}.jsonl"


class _Trace:
    def __init__(self, path: Path, mode: TraceMode) -> None:
        fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_APPEND, 0o600)
        self.file: IO[str] = open(fd, "a", buffering=1, encoding="utf-8")  # noqa: SIM115
        self.mode = mode
        self.salt = secrets.token_bytes(16)
        self.lock = threading.Lock()

    def write(self, ts: float, line: dict[str, Any]) -> None:
        text = json.dumps({"t": _iso(ts), **line}, ensure_ascii=False, default=str)
        with self.lock:
            self.file.write(text + "\n")


class _Handler(logging.Handler):
    def __init__(self, trace: _Trace) -> None:
        super().__init__(logging.DEBUG)
        self.trace = trace

    def emit(self, record: logging.LogRecord) -> None:
        if getattr(record, "no_trace", False):
            return
        try:
            msg = record.getMessage()
            if record.exc_info:
                msg += "\n" + logging.Formatter().formatException(record.exc_info)
            line = {"type": "log", "level": record.levelname, "logger": record.name, "msg": msg}
            self.trace.write(record.created, line)
        except Exception:
            self.handleError(record)


class _RedactPrivate(logging.Filter):
    """Redacted mode: ``Private`` log arguments become placeholders (file and stderr)."""

    def filter(self, record: logging.LogRecord) -> bool:
        if isinstance(record.args, tuple):
            record.args = tuple(
                text_placeholder(a) if isinstance(a, Private) else a for a in record.args
            )
        return True


_active: _Trace | None = None
_handler: _Handler | None = None
_filter = _RedactPrivate()
_LOGGER = logging.getLogger("sma")


def start(mode: TraceMode, data_dir: Path, now: datetime | None = None) -> Path:
    """Open this run's trace file and turn on debug logging into it."""
    global _active, _handler
    stop()
    directory = data_dir / "trace"
    directory.mkdir(mode=0o700, parents=True, exist_ok=True)
    path = directory / file_name(now or datetime.now(UTC))
    _active = _Trace(path, mode)
    _handler = _Handler(_active)
    if mode is TraceMode.REDACTED:
        for h in logging.getLogger().handlers:  # stderr: never the full text either
            h.addFilter(_filter)
        _handler.addFilter(_filter)
    _LOGGER.addHandler(_handler)
    _LOGGER.setLevel(logging.DEBUG)
    return path


def stop() -> None:
    global _active, _handler
    if _handler is not None:
        _LOGGER.removeHandler(_handler)
    for h in logging.getLogger().handlers:
        h.removeFilter(_filter)
    _LOGGER.setLevel(logging.NOTSET)
    if _active is not None:
        _active.file.close()
    _active = _handler = None


def envelope(frame: Any) -> None:
    """Write one received frame (parsed JSON, or ``{"raw": text}``); no-op when off."""
    t = _active
    if t is None:
        return
    data = redact(frame, t.salt) if t.mode is TraceMode.REDACTED else frame
    t.write(datetime.now(UTC).timestamp(), {"type": "envelope", "data": data})
