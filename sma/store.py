"""SQLite store: schema and every read and write SMA makes.

Rules:

- ``sma`` is the only writer. The database runs in WAL mode so readers (the
  web UI, ``python -m sma health`` in another process) never block the writer.
- Every write is one short ``BEGIN IMMEDIATE`` transaction (``Store._tx``),
  retried on ``SQLITE_BUSY``.
- **No network I/O happens inside a transaction.** Callers do their HTTP calls
  first or afterwards and pass the results in. No method here takes a callback.
- Times are integer Unix milliseconds (``now_ms()``), like Signal timestamps.
  Methods take an optional ``now`` so tests can fix the clock.
- Use one ``Store`` from the event-loop thread.
- The one sanctioned out-of-process write is ``python -m sma reset-password``
  (``Store.reset_admin_password``): one short transaction while ``serve`` runs.
"""

import sqlite3
import time
from collections.abc import Generator, Iterable
from contextlib import contextmanager
from dataclasses import dataclass
from enum import StrEnum
from pathlib import Path
from typing import Any

BUSY_RETRIES = 10
BUSY_SLEEP_S = 0.05

LOGIN_MAX_FAILURES = 5
LOGIN_LOCK_MS = 15 * 60 * 1000

BACKOFF_BASE_MS = 5_000
BACKOFF_MAX_MS = 15 * 60 * 1000


class Setting(StrEnum):
    """Keys of the ``settings`` table."""

    IMMICH_URL = "immich_url"
    IMMICH_KEY = "immich_key"
    BOT_ACI = "bot_aci"
    ADMIN_PASSWORD_HASH = "admin_password_hash"  # noqa: S105 - a key name
    PROFILE_NAME = "profile_name"
    USERNAME = "username"
    USERNAME_LINK = "username_link"
    SESSION_KEY = "session_key"
    # The Immich user the API key belongs to, learned from albums (see
    # ``immich_client.key_user_id``). Cleared when the Immich URL or key changes.
    IMMICH_USER_ID = "immich_user_id"
    # sha256 of the one-time setup token; deleted when the token is used.
    SETUP_TOKEN_HASH = "setup_token_hash"  # noqa: S105 - a key name


# Present once first-run setup is complete (the admin password aside).
SETUP_SETTINGS = (Setting.IMMICH_URL, Setting.IMMICH_KEY, Setting.BOT_ACI)


class GroupState(StrEnum):
    NEEDS_REVIEW = "needs_review"
    INVITED = "invited"
    ACTIVE = "active"
    PAUSED = "paused"
    LEFT = "left"


class JobState(StrEnum):
    PENDING = "pending"
    DONE = "done"
    HELD = "held"
    TRASHED = "trashed"
    FAILED = "failed"
    DISMISSED = "dismissed"  # a failed job the admin acknowledged: final


# Job states whose attachment must stay stored in signal-api.
_UNFINISHED = "('pending', 'held')"


# Admin actions (approve, decline, pause, resume, leave): allowed target states.
ADMIN_TRANSITIONS: dict[GroupState, frozenset[GroupState]] = {
    GroupState.NEEDS_REVIEW: frozenset({GroupState.ACTIVE, GroupState.LEFT}),
    GroupState.INVITED: frozenset({GroupState.ACTIVE, GroupState.LEFT}),
    GroupState.ACTIVE: frozenset({GroupState.PAUSED, GroupState.LEFT}),
    GroupState.PAUSED: frozenset({GroupState.ACTIVE, GroupState.LEFT}),
    GroupState.LEFT: frozenset(),
}


def sync_state(member: bool, current: GroupState | None) -> GroupState | None:
    """Map a group's REST ``member`` flag and SMA state to its new SMA state.

    ``current`` is None for a group SMA doesn't know. Returns None when the
    state stays unchanged. Combinations the spec's table doesn't list
    (``invited`` or ``needs_review`` still a member, ``invited`` or ``left``
    still not a member) are unchanged.
    """
    if member:
        if current is None or current is GroupState.LEFT:
            return GroupState.NEEDS_REVIEW
        return None
    if current is None:
        return GroupState.INVITED
    if current in (GroupState.ACTIVE, GroupState.PAUSED, GroupState.NEEDS_REVIEW):
        return GroupState.LEFT
    return None


def backoff_ms(attempts: int) -> int:
    """Delay before retry number ``attempts`` (1-based): 5 s doubling, capped at 15 min."""
    return min(BACKOFF_BASE_MS * 2 ** max(attempts - 1, 0), BACKOFF_MAX_MS)


def now_ms() -> int:
    return time.time_ns() // 1_000_000


class InvalidTransition(Exception):
    pass


@dataclass(frozen=True, slots=True)
class Group:
    id: str  # REST id: "group." + base64(internal_id)
    internal_id: str  # envelope groupInfo.groupId
    name: str
    member_count: int
    state: GroupState
    album_id: str | None
    previous_album_id: str | None
    album_unavailable: bool
    first_seen_at: int
    last_upload_at: int | None


@dataclass(frozen=True, slots=True)
class ObservedGroup:
    """One entry of ``GET /v1/groups/{aci}``, as far as the store cares."""

    id: str
    internal_id: str
    name: str
    member_count: int
    member: bool


@dataclass(frozen=True, slots=True)
class NewJob:
    attachment_id: str
    group_id: str
    album_id: str  # resolved by the caller from the group row at routing time
    sender_aci: str
    message_ts: int
    content_type: str
    # Immich asset description: the message text, then the sender's name.
    description: str = ""


@dataclass(frozen=True, slots=True)
class Job:
    id: int
    attachment_id: str
    group_id: str
    album_id: str
    sender_aci: str
    message_ts: int
    content_type: str
    description: str
    state: JobState
    attempts: int
    next_attempt_at: int
    last_error: str | None
    asset_id: str | None
    # Set once the album add succeeded (before the attachment DELETE, I4). Only
    # then does a 404 on the attachment mean "a previous run finished".
    album_added_at: int | None
    # Set right after this job's own ``POST /assets`` succeeded: the asset is
    # ours to describe, also on a replay that then sees a duplicate.
    uploaded_at: int | None
    receipt_sent: bool
    # signal-api refused the read receipt for good (4xx): not sent, not retried.
    receipt_error: str | None
    created_at: int
    updated_at: int


@dataclass(frozen=True, slots=True)
class Orphan:
    """A stored attachment no unfinished (pending or held) job references."""

    attachment_id: str
    first_seen_at: int


@dataclass(frozen=True, slots=True)
class AuditEntry:
    id: int
    at: int
    actor: str
    action: str
    detail: str


# Version 1 is the first deployed schema. Later changes append a migration to
# ``_MIGRATIONS``; ``PRAGMA user_version`` records how many have run.
_SCHEMA_V1 = """
CREATE TABLE settings (
    key   TEXT PRIMARY KEY,
    value TEXT NOT NULL
);

CREATE TABLE groups (
    id                TEXT PRIMARY KEY,
    internal_id       TEXT NOT NULL UNIQUE,
    name              TEXT NOT NULL DEFAULT '',
    member_count      INTEGER NOT NULL DEFAULT 0,
    state             TEXT NOT NULL
        CHECK (state IN ('needs_review', 'invited', 'active', 'paused', 'left')),
    album_id          TEXT,
    previous_album_id TEXT,
    album_unavailable INTEGER NOT NULL DEFAULT 0,
    first_seen_at     INTEGER NOT NULL,
    last_upload_at    INTEGER,
    updated_at        INTEGER NOT NULL
);

CREATE TABLE jobs (
    id              INTEGER PRIMARY KEY,
    attachment_id   TEXT NOT NULL UNIQUE,
    group_id        TEXT NOT NULL REFERENCES groups (id),
    album_id        TEXT NOT NULL,
    sender_aci      TEXT NOT NULL,
    message_ts      INTEGER NOT NULL,
    content_type    TEXT NOT NULL,
    state           TEXT NOT NULL DEFAULT 'pending'
        CHECK (state IN ('pending', 'done', 'held', 'trashed', 'failed')),
    attempts        INTEGER NOT NULL DEFAULT 0,
    next_attempt_at INTEGER NOT NULL,
    last_error      TEXT,
    asset_id        TEXT,
    -- set once the album add succeeded, before the attachment DELETE (I4)
    album_added_at  INTEGER,
    receipt_sent    INTEGER NOT NULL DEFAULT 0,
    receipt_error   TEXT,
    created_at      INTEGER NOT NULL,
    updated_at      INTEGER NOT NULL
);
CREATE INDEX jobs_pending ON jobs (state, next_attempt_at, id);
CREATE INDEX jobs_message ON jobs (sender_aci, message_ts);

CREATE TABLE audit_log (
    id     INTEGER PRIMARY KEY,
    at     INTEGER NOT NULL,
    actor  TEXT NOT NULL,
    action TEXT NOT NULL,
    detail TEXT NOT NULL DEFAULT ''
);

-- Single-row runtime state: login throttle and the last envelope received.
CREATE TABLE runtime (
    id                 INTEGER PRIMARY KEY CHECK (id = 1),
    login_failures     INTEGER NOT NULL DEFAULT 0,
    login_locked_until INTEGER NOT NULL DEFAULT 0,
    last_envelope_at   INTEGER
);
INSERT INTO runtime (id) VALUES (1);

-- signal-api lists attachments without timestamps, so an orphan's age is
-- counted from when SMA first saw it.
CREATE TABLE orphans (
    attachment_id TEXT PRIMARY KEY,
    first_seen_at INTEGER NOT NULL
);
"""

# Version 2: Signal reuses an attachment id when media is re-sent or forwarded,
# so a job is identified by (attachment, sender, message timestamp), not by the
# attachment alone. SQLite can't alter a UNIQUE constraint: rebuild the table
# (all rows kept) inside the migration's transaction.
_SCHEMA_V2 = """
CREATE TABLE jobs_v2 (
    id              INTEGER PRIMARY KEY,
    attachment_id   TEXT NOT NULL,
    group_id        TEXT NOT NULL REFERENCES groups (id),
    album_id        TEXT NOT NULL,
    sender_aci      TEXT NOT NULL,
    message_ts      INTEGER NOT NULL,
    content_type    TEXT NOT NULL,
    state           TEXT NOT NULL DEFAULT 'pending'
        CHECK (state IN ('pending', 'done', 'held', 'trashed', 'failed')),
    attempts        INTEGER NOT NULL DEFAULT 0,
    next_attempt_at INTEGER NOT NULL,
    last_error      TEXT,
    asset_id        TEXT,
    -- set once the album add succeeded, before the attachment DELETE (I4)
    album_added_at  INTEGER,
    receipt_sent    INTEGER NOT NULL DEFAULT 0,
    receipt_error   TEXT,
    created_at      INTEGER NOT NULL,
    updated_at      INTEGER NOT NULL,
    UNIQUE (attachment_id, sender_aci, message_ts)
);
INSERT INTO jobs_v2 (id, attachment_id, group_id, album_id, sender_aci, message_ts,
    content_type, state, attempts, next_attempt_at, last_error, asset_id, album_added_at,
    receipt_sent, receipt_error, created_at, updated_at)
SELECT id, attachment_id, group_id, album_id, sender_aci, message_ts,
    content_type, state, attempts, next_attempt_at, last_error, asset_id, album_added_at,
    receipt_sent, receipt_error, created_at, updated_at
FROM jobs;
DROP TABLE jobs;
ALTER TABLE jobs_v2 RENAME TO jobs;
CREATE INDEX jobs_pending ON jobs (state, next_attempt_at, id);
CREATE INDEX jobs_message ON jobs (sender_aci, message_ts);
"""

# Version 3: the Immich asset description captured at enqueue, and when this
# job uploaded its asset itself (only such assets get the description).
_SCHEMA_V3 = """
ALTER TABLE jobs ADD COLUMN description TEXT NOT NULL DEFAULT '';
ALTER TABLE jobs ADD COLUMN uploaded_at INTEGER;
"""

# Version 4: the final state ``dismissed`` (an admin acknowledged a failed job).
# SQLite can't alter a CHECK constraint: rebuild the table (all rows kept).
_SCHEMA_V4 = """
CREATE TABLE jobs_v4 (
    id              INTEGER PRIMARY KEY,
    attachment_id   TEXT NOT NULL,
    group_id        TEXT NOT NULL REFERENCES groups (id),
    album_id        TEXT NOT NULL,
    sender_aci      TEXT NOT NULL,
    message_ts      INTEGER NOT NULL,
    content_type    TEXT NOT NULL,
    state           TEXT NOT NULL DEFAULT 'pending'
        CHECK (state IN ('pending', 'done', 'held', 'trashed', 'failed', 'dismissed')),
    attempts        INTEGER NOT NULL DEFAULT 0,
    next_attempt_at INTEGER NOT NULL,
    last_error      TEXT,
    asset_id        TEXT,
    -- set once the album add succeeded, before the attachment DELETE (I4)
    album_added_at  INTEGER,
    receipt_sent    INTEGER NOT NULL DEFAULT 0,
    receipt_error   TEXT,
    created_at      INTEGER NOT NULL,
    updated_at      INTEGER NOT NULL,
    description     TEXT NOT NULL DEFAULT '',
    uploaded_at     INTEGER,
    UNIQUE (attachment_id, sender_aci, message_ts)
);
INSERT INTO jobs_v4 (id, attachment_id, group_id, album_id, sender_aci, message_ts,
    content_type, state, attempts, next_attempt_at, last_error, asset_id, album_added_at,
    receipt_sent, receipt_error, created_at, updated_at, description, uploaded_at)
SELECT id, attachment_id, group_id, album_id, sender_aci, message_ts,
    content_type, state, attempts, next_attempt_at, last_error, asset_id, album_added_at,
    receipt_sent, receipt_error, created_at, updated_at, description, uploaded_at
FROM jobs;
DROP TABLE jobs;
ALTER TABLE jobs_v4 RENAME TO jobs;
CREATE INDEX jobs_pending ON jobs (state, next_attempt_at, id);
CREATE INDEX jobs_message ON jobs (sender_aci, message_ts);
"""

# Index i upgrades user_version i -> i + 1; SCHEMA_VERSION == len(_MIGRATIONS).
_MIGRATIONS: list[str] = [_SCHEMA_V1, _SCHEMA_V2, _SCHEMA_V3, _SCHEMA_V4]
SCHEMA_VERSION = len(_MIGRATIONS)


def _group(row: sqlite3.Row) -> Group:
    return Group(
        id=row["id"],
        internal_id=row["internal_id"],
        name=row["name"],
        member_count=row["member_count"],
        state=GroupState(row["state"]),
        album_id=row["album_id"],
        previous_album_id=row["previous_album_id"],
        album_unavailable=bool(row["album_unavailable"]),
        first_seen_at=row["first_seen_at"],
        last_upload_at=row["last_upload_at"],
    )


def _job(row: sqlite3.Row) -> Job:
    return Job(
        id=row["id"],
        attachment_id=row["attachment_id"],
        group_id=row["group_id"],
        album_id=row["album_id"],
        sender_aci=row["sender_aci"],
        message_ts=row["message_ts"],
        content_type=row["content_type"],
        description=row["description"],
        state=JobState(row["state"]),
        attempts=row["attempts"],
        next_attempt_at=row["next_attempt_at"],
        last_error=row["last_error"],
        asset_id=row["asset_id"],
        album_added_at=row["album_added_at"],
        uploaded_at=row["uploaded_at"],
        receipt_sent=bool(row["receipt_sent"]),
        receipt_error=row["receipt_error"],
        created_at=row["created_at"],
        updated_at=row["updated_at"],
    )


class Store:
    def __init__(self, path: Path, *, read_only: bool = False) -> None:
        """Open (and create or migrate) the database.

        ``read_only`` (``python -m sma health``, a second process): open the
        existing file with ``mode=ro``; no pragmas, no migration, no writes.
        """
        if read_only:
            uri = f"{path.absolute().as_uri()}?mode=ro"
            self._db = sqlite3.connect(uri, uri=True, isolation_level=None, timeout=5.0)
            self._db.row_factory = sqlite3.Row
            return
        path.parent.mkdir(parents=True, exist_ok=True)
        # isolation_level=None: no implicit transactions; _tx() opens them.
        self._db = sqlite3.connect(path, isolation_level=None, timeout=5.0)
        self._db.row_factory = sqlite3.Row
        self._db.execute("PRAGMA journal_mode = WAL")
        self._db.execute("PRAGMA synchronous = NORMAL")
        self._db.execute("PRAGMA foreign_keys = ON")
        self._migrate()

    def close(self) -> None:
        self._db.close()

    # -- plumbing ---------------------------------------------------------

    @contextmanager
    def _tx(self) -> Generator[sqlite3.Connection]:
        """One short write transaction. No network I/O inside."""
        for attempt in range(BUSY_RETRIES):
            try:
                self._db.execute("BEGIN IMMEDIATE")
                break
            except sqlite3.OperationalError as e:
                if e.sqlite_errorcode != sqlite3.SQLITE_BUSY or attempt == BUSY_RETRIES - 1:
                    raise
                time.sleep(BUSY_SLEEP_S * (attempt + 1))
        try:
            yield self._db
        except BaseException:
            self._db.execute("ROLLBACK")
            raise
        self._db.execute("COMMIT")

    def _one(self, sql: str, params: Iterable[Any] = ()) -> sqlite3.Row | None:
        return self._db.execute(sql, tuple(params)).fetchone()

    def _all(self, sql: str, params: Iterable[Any] = ()) -> list[sqlite3.Row]:
        return self._db.execute(sql, tuple(params)).fetchall()

    def _migrate(self) -> None:
        with self._tx() as db:
            version = db.execute("PRAGMA user_version").fetchone()[0]
            if version > SCHEMA_VERSION:
                raise RuntimeError(f"database schema {version} is newer than {SCHEMA_VERSION}")
            for v in range(version, SCHEMA_VERSION):
                for stmt in _MIGRATIONS[v].split(";"):
                    if stmt.strip():
                        db.execute(stmt)
            db.execute(f"PRAGMA user_version = {SCHEMA_VERSION}")

    def schema_version(self) -> int:
        return self._db.execute("PRAGMA user_version").fetchone()[0]

    # -- settings ---------------------------------------------------------

    def get_setting(self, key: Setting) -> str | None:
        row = self._one("SELECT value FROM settings WHERE key = ?", (key,))
        return None if row is None else row["value"]

    def set_setting(self, key: Setting, value: str) -> None:
        with self._tx() as db:
            db.execute(
                "INSERT INTO settings (key, value) VALUES (?, ?)"
                " ON CONFLICT (key) DO UPDATE SET value = excluded.value",
                (key, value),
            )

    def delete_setting(self, key: Setting) -> None:
        with self._tx() as db:
            db.execute("DELETE FROM settings WHERE key = ?", (key,))

    def setup_complete(self) -> bool:
        """Immich URL + key and bot ACI are set (the admin password may be missing)."""
        return all(self.get_setting(k) for k in SETUP_SETTINGS)

    def use_setup_token(self, token_hash: str, settings: dict[Setting, str]) -> bool:
        """Consume the setup token and save ``settings`` in one transaction.

        Returns False (and changes nothing) if ``token_hash`` isn't the stored
        token hash, e.g. because a concurrent request used it first.
        """
        with self._tx() as db:
            used = db.execute(
                "DELETE FROM settings WHERE key = ? AND value = ?",
                (Setting.SETUP_TOKEN_HASH, token_hash),
            ).rowcount
            if not used:
                return False
            db.executemany(
                "INSERT INTO settings (key, value) VALUES (?, ?)"
                " ON CONFLICT (key) DO UPDATE SET value = excluded.value",
                settings.items(),
            )
            return True

    def reset_admin_password(self, token_hash: str, *, now: int | None = None) -> bool:
        """Delete only the admin password hash and store a new setup token hash.

        Returns False (and changes nothing) if setup was never completed.
        """
        t = now_ms() if now is None else now
        with self._tx() as db:
            keys = ", ".join("?" * len(SETUP_SETTINGS))
            done = db.execute(
                f"SELECT count(*) FROM settings WHERE key IN ({keys}) AND value != ''",  # noqa: S608
                SETUP_SETTINGS,
            ).fetchone()[0]
            if done != len(SETUP_SETTINGS):
                return False
            db.execute("DELETE FROM settings WHERE key = ?", (Setting.ADMIN_PASSWORD_HASH,))
            db.execute(
                "INSERT INTO settings (key, value) VALUES (?, ?)"
                " ON CONFLICT (key) DO UPDATE SET value = excluded.value",
                (Setting.SETUP_TOKEN_HASH, token_hash),
            )
            db.execute(
                "INSERT INTO audit_log (at, actor, action, detail) VALUES (?, ?, ?, ?)",
                (t, "cli", "password_reset", "admin password deleted; new setup token"),
            )
            return True

    # -- groups -----------------------------------------------------------

    def group(self, group_id: str) -> Group | None:
        row = self._one("SELECT * FROM groups WHERE id = ?", (group_id,))
        return None if row is None else _group(row)

    def group_by_internal_id(self, internal_id: str) -> Group | None:
        row = self._one("SELECT * FROM groups WHERE internal_id = ?", (internal_id,))
        return None if row is None else _group(row)

    def groups(self, states: Iterable[GroupState] | None = None) -> list[Group]:
        if states is None:
            rows = self._all("SELECT * FROM groups ORDER BY name, id")
        else:
            wanted = list(states)
            marks = ",".join("?" * len(wanted))
            rows = self._all(
                f"SELECT * FROM groups WHERE state IN ({marks}) ORDER BY name, id",  # noqa: S608
                wanted,
            )
        return [_group(r) for r in rows]

    def sync_groups(self, observed: Iterable[ObservedGroup], *, now: int | None = None) -> None:
        """Apply a ``GET /v1/groups`` result (fetched before this call) in one tx.

        New groups are inserted, names and member counts refreshed, and states
        changed per ``sync_state``. On a re-add (``left`` -> ``needs_review``)
        the old album becomes ``previous_album_id`` so the Inbox can preselect it.
        """
        t = now_ms() if now is None else now
        with self._tx() as db:
            for g in observed:
                row = db.execute("SELECT state FROM groups WHERE id = ?", (g.id,)).fetchone()
                current = None if row is None else GroupState(row["state"])
                new = sync_state(g.member, current)
                if row is None:
                    if new is None:  # unreachable: unknown groups always get a state
                        continue
                    db.execute(
                        "INSERT INTO groups (id, internal_id, name, member_count, state,"
                        " first_seen_at, updated_at) VALUES (?, ?, ?, ?, ?, ?, ?)",
                        (g.id, g.internal_id, g.name, g.member_count, new, t, t),
                    )
                    continue
                db.execute(
                    "UPDATE groups SET name = ?, member_count = ?, updated_at = ? WHERE id = ?",
                    (g.name, g.member_count, t, g.id),
                )
                if new is GroupState.NEEDS_REVIEW:  # re-added after leaving
                    db.execute(
                        "UPDATE groups SET state = ?,"
                        " previous_album_id = coalesce(album_id, previous_album_id),"
                        " album_id = NULL, album_unavailable = 0 WHERE id = ?",
                        (new, g.id),
                    )
                elif new is not None:
                    db.execute("UPDATE groups SET state = ? WHERE id = ?", (new, g.id))

    def transition_group(
        self,
        group_id: str,
        to: GroupState,
        *,
        album_id: str | None = None,
        now: int | None = None,
    ) -> Group:
        """Admin action: approve/resume (``active``), pause, decline/leave (``left``).

        Network calls (create album, join, quit) happen before this call.
        Approving requires ``album_id``; resuming keeps the current album.
        """
        t = now_ms() if now is None else now
        with self._tx() as db:
            row = db.execute("SELECT * FROM groups WHERE id = ?", (group_id,)).fetchone()
            if row is None:
                raise KeyError(group_id)
            current = GroupState(row["state"])
            if to not in ADMIN_TRANSITIONS[current]:
                raise InvalidTransition(f"{group_id}: {current} -> {to}")
            album = album_id or row["album_id"]
            if to is GroupState.ACTIVE and album is None:
                raise InvalidTransition(f"{group_id}: activating needs an album")
            db.execute(
                "UPDATE groups SET state = ?, album_id = ?, updated_at = ?,"
                " album_unavailable = CASE WHEN ? IS NULL THEN album_unavailable ELSE 0 END"
                " WHERE id = ?",
                (to, album, t, album_id, group_id),
            )
            new = db.execute("SELECT * FROM groups WHERE id = ?", (group_id,)).fetchone()
        return _group(new)

    def set_group_album(self, group_id: str, album_id: str, *, now: int | None = None) -> None:
        """Change a group's album (remap). Clears the "album unavailable" flag."""
        t = now_ms() if now is None else now
        with self._tx() as db:
            cur = db.execute(
                "UPDATE groups SET album_id = ?, album_unavailable = 0, updated_at = ?"
                " WHERE id = ?",
                (album_id, t, group_id),
            )
            if cur.rowcount == 0:
                raise KeyError(group_id)

    # -- jobs -------------------------------------------------------------

    def enqueue(self, jobs: Iterable[NewJob], *, now: int | None = None) -> int:
        """Insert one envelope's jobs in one tx. Returns rows added.

        A job is identified by (attachment, sender, message timestamp): a replayed
        envelope adds nothing, while a re-sent or forwarded photo (Signal reuses
        its attachment id) is a new message and gets its own job.
        """
        t = now_ms() if now is None else now
        added = 0
        with self._tx() as db:
            for j in jobs:
                cur = db.execute(
                    "INSERT OR IGNORE INTO jobs (attachment_id, group_id, album_id, sender_aci,"
                    " message_ts, content_type, description, next_attempt_at, created_at,"
                    " updated_at) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                    (
                        j.attachment_id,
                        j.group_id,
                        j.album_id,
                        j.sender_aci,
                        j.message_ts,
                        j.content_type,
                        j.description,
                        t,
                        t,
                        t,
                    ),
                )
                added += cur.rowcount
        return added

    def job(self, job_id: int) -> Job | None:
        row = self._one("SELECT * FROM jobs WHERE id = ?", (job_id,))
        return None if row is None else _job(row)

    def jobs(self, states: Iterable[JobState], *, limit: int = 100) -> list[Job]:
        wanted = list(states)
        marks = ",".join("?" * len(wanted))
        rows = self._all(
            f"SELECT * FROM jobs WHERE state IN ({marks})"  # noqa: S608
            " ORDER BY updated_at DESC, id DESC LIMIT ?",
            [*wanted, limit],
        )
        return [_job(r) for r in rows]

    def job_counts(self) -> dict[str, dict[JobState, int]]:
        """Per group id: number of jobs in each state (Groups page)."""
        counts: dict[str, dict[JobState, int]] = {}
        for r in self._all("SELECT group_id, state, count(*) AS n FROM jobs GROUP BY 1, 2"):
            counts.setdefault(r["group_id"], {})[JobState(r["state"])] = r["n"]
        return counts

    def attachment_ids(self) -> set[str]:
        """All attachment ids any job references."""
        return {r["attachment_id"] for r in self._all("SELECT attachment_id FROM jobs")}

    def has_unfinished_job(self, attachment_id: str, *, except_job: int | None = None) -> bool:
        """True if a ``pending`` or ``held`` job (other than ``except_job``) still
        needs the stored attachment. Signal reuses attachment ids for re-sent and
        forwarded media, so several jobs can share one; it is deleted only once
        none of them needs it any more."""
        row = self._one(
            f"SELECT 1 FROM jobs WHERE attachment_id = ? AND state IN {_UNFINISHED}"  # noqa: S608
            " AND id IS NOT ?",
            (attachment_id, except_job),
        )
        return row is not None

    def next_pending_job(self, *, now: int | None = None) -> Job | None:
        """The oldest pending job whose backoff has elapsed."""
        t = now_ms() if now is None else now
        row = self._one(
            "SELECT * FROM jobs WHERE state = 'pending' AND next_attempt_at <= ?"
            " ORDER BY id LIMIT 1",
            (t,),
        )
        return None if row is None else _job(row)

    def next_attempt_due(self) -> int | None:
        """Earliest ``next_attempt_at`` of any pending job, to know how long to sleep."""
        row = self._one("SELECT min(next_attempt_at) AS t FROM jobs WHERE state = 'pending'")
        return None if row is None else row["t"]

    def oldest_pending_created_at(self) -> int | None:
        row = self._one("SELECT min(created_at) AS t FROM jobs WHERE state = 'pending'")
        return None if row is None else row["t"]

    def _finish(
        self,
        db: sqlite3.Connection,
        job_id: int,
        state: JobState,
        t: int,
        *,
        error: str | None = None,
        asset_id: str | None = None,
    ) -> None:
        cur = db.execute(
            "UPDATE jobs SET state = ?, last_error = ?, asset_id = coalesce(?, asset_id),"
            " updated_at = ? WHERE id = ?",
            (state, error, asset_id, t, job_id),
        )
        if cur.rowcount == 0:
            raise KeyError(job_id)

    def mark_uploaded(self, job_id: int, asset_id: str, *, now: int | None = None) -> None:
        """This job's ``POST /assets`` created the asset. Committed before the description."""
        t = now_ms() if now is None else now
        with self._tx() as db:
            cur = db.execute(
                "UPDATE jobs SET asset_id = ?, uploaded_at = ?, updated_at = ? WHERE id = ?",
                (asset_id, t, t, job_id),
            )
            if cur.rowcount == 0:
                raise KeyError(job_id)

    def mark_album_added(self, job_id: int, asset_id: str, *, now: int | None = None) -> None:
        """The album add succeeded. Committed before the attachment DELETE (I4)."""
        t = now_ms() if now is None else now
        with self._tx() as db:
            cur = db.execute(
                "UPDATE jobs SET asset_id = ?, album_added_at = ?, updated_at = ? WHERE id = ?",
                (asset_id, t, t, job_id),
            )
            if cur.rowcount == 0:
                raise KeyError(job_id)

    def mark_done(
        self,
        job_id: int,
        asset_id: str | None,
        *,
        warning: str | None = None,
        now: int | None = None,
    ) -> None:
        """Album add succeeded and the attachment is deleted (or was already gone).

        The caller has recorded the album add first (``mark_album_added``).
        ``warning`` (e.g. the description was refused) is kept as ``last_error``.
        """
        t = now_ms() if now is None else now
        with self._tx() as db:
            self._finish(db, job_id, JobState.DONE, t, error=warning, asset_id=asset_id)
            if asset_id is not None:
                db.execute(
                    "UPDATE groups SET last_upload_at = ?"
                    " WHERE id = (SELECT group_id FROM jobs WHERE id = ?)",
                    (t, job_id),
                )

    def mark_held(
        self, job_id: int, error: str, *, asset_id: str | None = None, now: int | None = None
    ) -> None:
        """Album add returned 400: keep the attachment, flag the group's album."""
        t = now_ms() if now is None else now
        with self._tx() as db:
            self._finish(db, job_id, JobState.HELD, t, error=error, asset_id=asset_id)
            db.execute(
                "UPDATE groups SET album_unavailable = 1, updated_at = ?"
                " WHERE id = (SELECT group_id FROM jobs WHERE id = ?)",
                (t, job_id),
            )

    def mark_trashed(self, job_id: int, *, now: int | None = None) -> None:
        t = now_ms() if now is None else now
        with self._tx() as db:
            self._finish(db, job_id, JobState.TRASHED, t, error="duplicate is in Immich trash")

    def mark_failed(self, job_id: int, error: str, *, now: int | None = None) -> None:
        """Permanent failure: no automatic retry, shown on Activity."""
        t = now_ms() if now is None else now
        with self._tx() as db:
            self._finish(db, job_id, JobState.FAILED, t, error=error)

    def dismiss_job(self, job_id: int, *, now: int | None = None) -> None:
        """Admin Dismiss of a failed job: ``dismissed``, final (never retried, no
        receipt, its attachment unprotected). ``last_error`` is kept for history."""
        t = now_ms() if now is None else now
        with self._tx() as db:
            cur = db.execute(
                "UPDATE jobs SET state = 'dismissed', updated_at = ?"
                " WHERE id = ? AND state = 'failed'",
                (t, job_id),
            )
            if cur.rowcount == 0:
                raise InvalidTransition(f"job {job_id} is not failed")

    def schedule_retry(self, job_id: int, error: str, *, now: int | None = None) -> int:
        """Transient failure: stay pending, back off. Returns the next attempt time."""
        t = now_ms() if now is None else now
        with self._tx() as db:
            row = db.execute("SELECT attempts FROM jobs WHERE id = ?", (job_id,)).fetchone()
            if row is None:
                raise KeyError(job_id)
            attempts = row["attempts"] + 1
            due = t + backoff_ms(attempts)
            db.execute(
                "UPDATE jobs SET state = 'pending', attempts = ?, next_attempt_at = ?,"
                " last_error = ?, updated_at = ? WHERE id = ?",
                (attempts, due, error, t, job_id),
            )
        return due

    def retry_job(self, job_id: int, *, now: int | None = None) -> None:
        """Admin Retry of a held or failed job: pending now, current album.

        The album is re-resolved from the group so that "remap, then Retry" works.
        ``trashed`` is final (the earlier copy is in Immich's trash on purpose):
        never retryable.
        """
        t = now_ms() if now is None else now
        with self._tx() as db:
            cur = db.execute(
                "UPDATE jobs SET state = 'pending', attempts = 0, next_attempt_at = ?,"
                " last_error = NULL, updated_at = ?,"
                " album_id = coalesce("
                "   (SELECT album_id FROM groups WHERE groups.id = jobs.group_id), album_id)"
                " WHERE id = ? AND state IN ('held', 'failed')",
                (t, t, job_id),
            )
            if cur.rowcount == 0:
                row = db.execute("SELECT state FROM jobs WHERE id = ?", (job_id,)).fetchone()
                if row is not None and row["state"] == JobState.TRASHED:
                    raise InvalidTransition(
                        f"job {job_id} is trashed: final, its earlier copy is in Immich trash"
                    )
                raise InvalidTransition(f"job {job_id} is not held or failed")

    def message_needs_receipt(self, sender_aci: str, message_ts: int) -> bool:
        """True when every job of the message is ``done`` and no receipt was sent
        yet, nor refused for good (``receipt_error``)."""
        row = self._one(
            "SELECT count(*) AS n,"
            " sum(state = 'done') AS done,"
            " sum(receipt_sent) AS sent,"
            " count(receipt_error) AS refused"
            " FROM jobs WHERE sender_aci = ? AND message_ts = ?",
            (sender_aci, message_ts),
        )
        if row is None or row["n"] == 0:
            return False
        return row["done"] == row["n"] and row["sent"] < row["n"] and row["refused"] == 0

    def messages_needing_receipt(self) -> list[tuple[str, int]]:
        """(sender, message ts) of every message that ``message_needs_receipt``."""
        rows = self._all(
            "SELECT sender_aci, message_ts FROM jobs WHERE receipt_sent = 0"
            " GROUP BY sender_aci, message_ts"
            " HAVING (SELECT count(*) FROM jobs j WHERE j.sender_aci = jobs.sender_aci"
            "         AND j.message_ts = jobs.message_ts"
            "         AND (j.state != 'done' OR j.receipt_error IS NOT NULL)) = 0"
            " ORDER BY min(id)"
        )
        return [(r["sender_aci"], r["message_ts"]) for r in rows]

    def mark_receipt_sent(
        self, sender_aci: str, message_ts: int, *, now: int | None = None
    ) -> None:
        t = now_ms() if now is None else now
        with self._tx() as db:
            db.execute(
                "UPDATE jobs SET receipt_sent = 1, updated_at = ?"
                " WHERE sender_aci = ? AND message_ts = ?",
                (t, sender_aci, message_ts),
            )

    def mark_receipt_failed(
        self, sender_aci: str, message_ts: int, error: str, *, now: int | None = None
    ) -> None:
        """signal-api refused the receipt for good: record why, stop retrying it.

        ``receipt_sent`` stays 0: the receipt was not sent. The audit log gets
        an entry so the admin sees it on the Activity page.
        """
        t = now_ms() if now is None else now
        with self._tx() as db:
            db.execute(
                "UPDATE jobs SET receipt_error = ?, updated_at = ?"
                " WHERE sender_aci = ? AND message_ts = ?",
                (error, t, sender_aci, message_ts),
            )
            db.execute(
                "INSERT INTO audit_log (at, actor, action, detail) VALUES (?, ?, ?, ?)",
                (t, "uploader", "receipt_failed", f"{sender_aci}/{message_ts}: {error}"),
            )

    # -- orphaned attachments --------------------------------------------

    def observe_orphans(self, stored: Iterable[str], *, now: int | None = None) -> list[Orphan]:
        """Record which of signal-api's ``stored`` attachment ids no unfinished
        (``pending`` or ``held``) job references.

        ``stored`` is a ``GET /v1/attachments`` result fetched before this call.
        New orphans get ``first_seen_at = now``; rows for attachments that are
        gone or now referenced by an unfinished job are dropped. Returns the orphans, oldest first.
        """
        t = now_ms() if now is None else now
        with self._tx() as db:
            referenced = {
                r[0]
                for r in db.execute(
                    f"SELECT attachment_id FROM jobs WHERE state IN {_UNFINISHED}"  # noqa: S608
                )
            }
            orphans = set(stored) - referenced
            known = {r[0] for r in db.execute("SELECT attachment_id FROM orphans")}
            db.executemany(
                "DELETE FROM orphans WHERE attachment_id = ?", [(a,) for a in known - orphans]
            )
            db.executemany(
                "INSERT INTO orphans (attachment_id, first_seen_at) VALUES (?, ?)",
                [(a, t) for a in orphans - known],
            )
            rows = db.execute(
                "SELECT * FROM orphans ORDER BY first_seen_at, attachment_id"
            ).fetchall()
        return [Orphan(r["attachment_id"], r["first_seen_at"]) for r in rows]

    def forget_orphan(self, attachment_id: str) -> None:
        with self._tx() as db:
            db.execute("DELETE FROM orphans WHERE attachment_id = ?", (attachment_id,))

    # -- audit log --------------------------------------------------------

    def audit(self, actor: str, action: str, detail: str = "", *, now: int | None = None) -> None:
        t = now_ms() if now is None else now
        with self._tx() as db:
            db.execute(
                "INSERT INTO audit_log (at, actor, action, detail) VALUES (?, ?, ?, ?)",
                (t, actor, action, detail),
            )

    def audit_log(self, *, limit: int = 100) -> list[AuditEntry]:
        rows = self._all("SELECT * FROM audit_log ORDER BY id DESC LIMIT ?", (limit,))
        return [AuditEntry(r["id"], r["at"], r["actor"], r["action"], r["detail"]) for r in rows]

    # -- runtime state: login throttle, last envelope ---------------------

    def login_locked(self, *, now: int | None = None) -> bool:
        t = now_ms() if now is None else now
        row = self._one("SELECT login_locked_until FROM runtime WHERE id = 1")
        return row is not None and row["login_locked_until"] > t

    def record_login_failure(self, *, now: int | None = None) -> bool:
        """Count a failed login. Returns True if this failure locked login."""
        t = now_ms() if now is None else now
        with self._tx() as db:
            failures = (
                db.execute("SELECT login_failures FROM runtime WHERE id = 1").fetchone()[0] + 1
            )
            if failures >= LOGIN_MAX_FAILURES:
                db.execute(
                    "UPDATE runtime SET login_failures = 0, login_locked_until = ? WHERE id = 1",
                    (t + LOGIN_LOCK_MS,),
                )
                return True
            db.execute("UPDATE runtime SET login_failures = ? WHERE id = 1", (failures,))
            return False

    def reset_login_failures(self) -> None:
        with self._tx() as db:
            db.execute("UPDATE runtime SET login_failures = 0, login_locked_until = 0 WHERE id = 1")

    def record_envelope(self, *, now: int | None = None) -> None:
        t = now_ms() if now is None else now
        with self._tx() as db:
            db.execute("UPDATE runtime SET last_envelope_at = ? WHERE id = 1", (t,))

    def last_envelope_at(self) -> int | None:
        row = self._one("SELECT last_envelope_at FROM runtime WHERE id = 1")
        return None if row is None else row["last_envelope_at"]
