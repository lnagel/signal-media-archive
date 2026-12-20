import sqlite3
import threading
from collections.abc import Iterator
from pathlib import Path

import pytest

import sma.store as store_mod
from sma.store import (
    LOGIN_LOCK_MS,
    LOGIN_MAX_FAILURES,
    SCHEMA_VERSION,
    GroupState,
    InvalidTransition,
    JobState,
    NewJob,
    ObservedGroup,
    Setting,
    Store,
    backoff_ms,
    sync_state,
)

GID = "group.YWJj"
SENDER = "0a1b2c3d-4e5f-6071-8293-a4b5c6d7e8f9"
OTHER = "99999999-8888-7777-6666-555555555555"


@pytest.fixture
def store(tmp_path: Path) -> Iterator[Store]:
    s = Store(tmp_path / "sma.sqlite3")
    yield s
    s.close()


def observed(member: bool = True, gid: str = GID, name: str = "Family") -> ObservedGroup:
    return ObservedGroup(
        id=gid, internal_id=gid.removeprefix("group."), name=name, member_count=4, member=member
    )


def active_group(store: Store, album: str = "album-1") -> None:
    store.sync_groups([observed()], now=1)
    store.transition_group(GID, GroupState.ACTIVE, album_id=album, now=2)


def new_job(att: str, ts: int = 1000, sender: str = SENDER) -> NewJob:
    return NewJob(att, GID, "album-1", sender, ts, "image/jpeg")


# -- pure functions -----------------------------------------------------------


@pytest.mark.parametrize(
    ("member", "current", "expected"),
    [
        (True, None, GroupState.NEEDS_REVIEW),
        (True, GroupState.LEFT, GroupState.NEEDS_REVIEW),
        (True, GroupState.ACTIVE, None),
        (True, GroupState.PAUSED, None),
        (True, GroupState.NEEDS_REVIEW, None),
        (True, GroupState.INVITED, None),
        (False, GroupState.ACTIVE, GroupState.LEFT),
        (False, GroupState.PAUSED, GroupState.LEFT),
        (False, GroupState.NEEDS_REVIEW, GroupState.LEFT),
        (False, None, GroupState.INVITED),
        (False, GroupState.INVITED, None),
        (False, GroupState.LEFT, None),
    ],
)
def test_sync_state(member: bool, current: GroupState | None, expected: GroupState | None) -> None:
    assert sync_state(member, current) is expected


def test_backoff() -> None:
    assert [backoff_ms(n) for n in (1, 2, 3)] == [5_000, 10_000, 20_000]
    assert backoff_ms(50) == 15 * 60 * 1000


# -- schema and settings --------------------------------------------------------


def test_schema_wal_and_reopen(tmp_path: Path) -> None:
    path = tmp_path / "sub" / "sma.sqlite3"
    s = Store(path)
    s.set_setting(Setting.BOT_ACI, SENDER)
    s.close()
    s = Store(path)
    assert s.schema_version() == SCHEMA_VERSION
    assert s.get_setting(Setting.BOT_ACI) == SENDER
    s.close()
    con = sqlite3.connect(path)
    assert con.execute("PRAGMA journal_mode").fetchone()[0] == "wal"
    con.close()


def test_schema_is_version_4(tmp_path: Path) -> None:
    s = Store(tmp_path / "sma.sqlite3")
    assert s.schema_version() == SCHEMA_VERSION == 4
    s.close()


def test_migration_v1_to_v2_keeps_jobs_and_rekeys_them(tmp_path: Path) -> None:
    path = tmp_path / "sma.sqlite3"
    con = sqlite3.connect(path)
    con.executescript(store_mod._SCHEMA_V1)
    con.execute("PRAGMA user_version = 1")
    con.execute(
        "INSERT INTO groups (id, internal_id, state, album_id, first_seen_at, updated_at)"
        " VALUES (?, 'YWJj', 'active', 'album-1', 1, 1)",
        (GID,),
    )
    con.executemany(
        "INSERT INTO jobs (id, attachment_id, group_id, album_id, sender_aci, message_ts,"
        " content_type, state, attempts, next_attempt_at, last_error, asset_id,"
        " album_added_at, receipt_sent, receipt_error, created_at, updated_at)"
        " VALUES (?, ?, ?, 'album-1', ?, ?, 'video/mp4', ?, ?, 5, ?, ?, ?, ?, NULL, 3, 4)",
        [
            (7, "gif", GID, SENDER, 1000, "done", 0, None, "asset-1", 9, 1),
            (9, "p1", GID, SENDER, 2000, "pending", 2, "immich down", None, None, 0),
        ],
    )
    con.commit()
    con.close()

    s = Store(path)
    assert s.schema_version() == SCHEMA_VERSION
    gif, p1 = sorted(s.jobs(list(JobState)), key=lambda j: j.id)
    assert (gif.id, gif.attachment_id, gif.state, gif.asset_id, gif.album_added_at) == (
        7,
        "gif",
        JobState.DONE,
        "asset-1",
        9,
    )
    assert gif.receipt_sent
    assert (p1.id, p1.state, p1.attempts, p1.last_error, p1.next_attempt_at) == (
        9,
        JobState.PENDING,
        2,
        "immich down",
        5,
    )
    # the same attachment in a new message now gets its own job; a replay doesn't
    assert s.enqueue([new_job("gif", ts=3000)], now=10) == 1
    assert s.enqueue([new_job("gif", ts=1000)], now=10) == 0
    nxt = s.next_pending_job(now=10)
    assert nxt is not None
    assert nxt.id == 9  # ids kept, oldest first
    indexes = {r[0] for r in s._db.execute("SELECT name FROM sqlite_master WHERE type='index'")}
    assert {"jobs_pending", "jobs_message"} <= indexes
    assert s._db.execute("PRAGMA foreign_key_check").fetchall() == []
    s.close()


def test_migration_v2_to_v3_keeps_jobs_and_adds_description(tmp_path: Path) -> None:
    path = tmp_path / "sma.sqlite3"
    con = sqlite3.connect(path)
    con.executescript(store_mod._SCHEMA_V1)
    con.executescript(store_mod._SCHEMA_V2)
    con.execute("PRAGMA user_version = 2")
    con.execute(
        "INSERT INTO groups (id, internal_id, state, album_id, first_seen_at, updated_at)"
        " VALUES (?, 'YWJj', 'active', 'album-1', 1, 1)",
        (GID,),
    )
    con.executemany(
        "INSERT INTO jobs (id, attachment_id, group_id, album_id, sender_aci, message_ts,"
        " content_type, state, attempts, next_attempt_at, last_error, asset_id,"
        " album_added_at, receipt_sent, receipt_error, created_at, updated_at)"
        " VALUES (?, ?, ?, 'album-1', ?, ?, 'image/jpeg', ?, ?, 5, ?, ?, ?, ?, NULL, 3, 4)",
        [
            (7, "gif", GID, SENDER, 1000, "done", 0, None, "asset-1", 9, 1),
            (8, "gif", GID, OTHER, 1500, "done", 0, None, "asset-1", 9, 1),
            (9, "p1", GID, SENDER, 2000, "pending", 2, "immich down", None, None, 0),
        ],
    )
    con.commit()
    con.close()

    s = Store(path)
    assert s.schema_version() == SCHEMA_VERSION
    jobs = sorted(s.jobs(list(JobState)), key=lambda j: j.id)
    assert [(j.id, j.attachment_id, j.state, j.asset_id) for j in jobs] == [
        (7, "gif", JobState.DONE, "asset-1"),
        (8, "gif", JobState.DONE, "asset-1"),
        (9, "p1", JobState.PENDING, None),
    ]
    assert all(j.description == "" and j.uploaded_at is None for j in jobs)
    assert (jobs[2].attempts, jobs[2].last_error) == (2, "immich down")
    # the pending job carries on without a description (skipped)
    nxt = s.next_pending_job(now=10)
    assert nxt is not None
    assert nxt.id == 9
    assert s.enqueue([NewJob("p2", GID, "album-1", SENDER, 3000, "image/jpeg", "Hi\nAlice")]) == 1
    (p2,) = [j for j in s.jobs(list(JobState)) if j.attachment_id == "p2"]
    assert p2.description == "Hi\nAlice"
    s.close()


def test_migration_v3_to_v4_keeps_jobs_and_allows_dismissed(tmp_path: Path) -> None:
    path = tmp_path / "sma.sqlite3"
    con = sqlite3.connect(path)
    for schema in (store_mod._SCHEMA_V1, store_mod._SCHEMA_V2, store_mod._SCHEMA_V3):
        con.executescript(schema)
    con.execute("PRAGMA user_version = 3")
    con.execute(
        "INSERT INTO groups (id, internal_id, state, album_id, first_seen_at, updated_at)"
        " VALUES (?, 'YWJj', 'active', 'album-1', 1, 1)",
        (GID,),
    )
    con.executemany(
        "INSERT INTO jobs (id, attachment_id, group_id, album_id, sender_aci, message_ts,"
        " content_type, state, attempts, next_attempt_at, last_error, asset_id,"
        " album_added_at, receipt_sent, receipt_error, created_at, updated_at,"
        " description, uploaded_at)"
        " VALUES (?, ?, ?, 'album-1', ?, ?, 'image/jpeg', ?, 0, 5, ?, ?, ?, ?, ?, 3, 4, ?, ?)",
        [
            (7, "gif", GID, SENDER, 1000, "done", None, "asset-1", 9, 1, None, "Hi", 8),
            (8, "p1", GID, OTHER, 1500, "failed", "415", None, None, 0, "HTTP 400", "", None),
            (9, "p2", GID, SENDER, 2000, "trashed", "in trash", None, None, 0, None, "", None),
            (10, "p3", GID, SENDER, 2500, "held", "400", "asset-3", None, 0, None, "Yo", 6),
        ],
    )
    con.commit()
    before = con.execute("SELECT * FROM jobs ORDER BY id").fetchall()
    con.close()

    s = Store(path)
    assert s.schema_version() == SCHEMA_VERSION == 4
    after = s._db.execute("SELECT * FROM jobs ORDER BY id").fetchall()
    assert [tuple(r) for r in after] == before  # every row and column kept, same order
    indexes = {r[0] for r in s._db.execute("SELECT name FROM sqlite_master WHERE type='index'")}
    assert {"jobs_pending", "jobs_message"} <= indexes
    assert s._db.execute("PRAGMA foreign_key_check").fetchall() == []
    s.dismiss_job(8)
    dismissed = s.job(8)
    assert dismissed is not None
    assert (dismissed.state, dismissed.last_error) == (JobState.DISMISSED, "415")
    with pytest.raises(sqlite3.IntegrityError):
        s._db.execute("UPDATE jobs SET state = 'bogus' WHERE id = 7")
    assert s.enqueue([new_job("gif", ts=3000)], now=10) == 1
    assert s.enqueue([new_job("gif", ts=1000)], now=10) == 0
    s.close()


def test_read_only_never_writes_or_migrates(tmp_path: Path) -> None:
    path = tmp_path / "sma.sqlite3"
    sqlite3.connect(path).close()  # an existing, empty database (user_version 0)
    ro = Store(path, read_only=True)
    assert ro.schema_version() == 0  # not migrated
    assert ro._db.execute("PRAGMA journal_mode").fetchone()[0] == "delete"  # no pragmas set
    ro.close()

    rw = Store(path)
    rw.set_setting(Setting.BOT_ACI, SENDER)
    ro = Store(path, read_only=True)
    assert ro.get_setting(Setting.BOT_ACI) == SENDER  # sees the writer's data
    with pytest.raises(sqlite3.OperationalError, match="readonly"):
        ro.set_setting(Setting.BOT_ACI, "x")
    ro.close()
    rw.close()
    with pytest.raises(sqlite3.OperationalError):
        Store(tmp_path / "missing.sqlite3", read_only=True).get_setting(Setting.BOT_ACI)
    assert not (tmp_path / "missing.sqlite3").exists()


def test_newer_schema_refused(tmp_path: Path) -> None:
    path = tmp_path / "sma.sqlite3"
    Store(path).close()
    con = sqlite3.connect(path)
    con.execute(f"PRAGMA user_version = {SCHEMA_VERSION + 1}")
    con.close()
    with pytest.raises(RuntimeError, match="newer"):
        Store(path)


def test_settings(store: Store) -> None:
    assert store.get_setting(Setting.IMMICH_URL) is None
    store.set_setting(Setting.IMMICH_URL, "https://a")
    store.set_setting(Setting.IMMICH_URL, "https://b")
    assert store.get_setting(Setting.IMMICH_URL) == "https://b"


def test_failed_tx_rolls_back(store: Store) -> None:
    active_group(store)
    with pytest.raises(sqlite3.IntegrityError):
        store.enqueue([new_job("a"), NewJob("b", "group.unknown", "x", SENDER, 1, "image/jpeg")])
    assert store.attachment_ids() == set()


def test_busy_begin_is_retried(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(store_mod, "BUSY_SLEEP_S", 0.01)
    path = tmp_path / "sma.sqlite3"
    s = Store(path)
    s._db.execute("PRAGMA busy_timeout = 0")  # rely on our retry loop only
    other = sqlite3.connect(path, isolation_level=None, check_same_thread=False)
    other.execute("BEGIN IMMEDIATE")
    with pytest.raises(sqlite3.OperationalError, match="locked"):
        s.set_setting(Setting.USERNAME, "bot.01")
    release = threading.Timer(0.05, lambda: other.execute("COMMIT"))
    release.start()
    s.set_setting(Setting.USERNAME, "bot.01")  # succeeds once the other writer commits
    release.join()
    assert s.get_setting(Setting.USERNAME) == "bot.01"
    other.close()
    s.close()


# -- groups ---------------------------------------------------------------------


def test_sync_new_member_group_needs_review(store: Store) -> None:
    store.sync_groups([observed()], now=5)
    g = store.group(GID)
    assert g is not None
    assert g.state is GroupState.NEEDS_REVIEW
    assert g.first_seen_at == 5
    assert store.group_by_internal_id("YWJj") == g


def test_sync_unknown_non_member_is_invited(store: Store) -> None:
    store.sync_groups([observed(member=False)])
    g = store.group(GID)
    assert g is not None
    assert g.state is GroupState.INVITED


def test_sync_updates_name_keeps_active(store: Store) -> None:
    active_group(store)
    store.sync_groups([observed(name="Renamed")], now=10)
    g = store.group(GID)
    assert g is not None
    assert (g.state, g.name, g.album_id) == (GroupState.ACTIVE, "Renamed", "album-1")


def test_removed_then_readded_preselects_previous_album(store: Store) -> None:
    active_group(store)
    store.sync_groups([observed(member=False)])
    g = store.group(GID)
    assert g is not None
    assert g.state is GroupState.LEFT
    assert g.album_id == "album-1"
    store.sync_groups([observed()])
    g = store.group(GID)
    assert g is not None
    assert (g.state, g.album_id, g.previous_album_id) == (GroupState.NEEDS_REVIEW, None, "album-1")


def test_admin_transitions(store: Store) -> None:
    store.sync_groups([observed()])
    with pytest.raises(InvalidTransition, match="album"):
        store.transition_group(GID, GroupState.ACTIVE)
    with pytest.raises(InvalidTransition):
        store.transition_group(GID, GroupState.PAUSED)
    assert store.transition_group(GID, GroupState.ACTIVE, album_id="a").state is GroupState.ACTIVE
    assert store.transition_group(GID, GroupState.PAUSED).state is GroupState.PAUSED
    resumed = store.transition_group(GID, GroupState.ACTIVE)
    assert (resumed.state, resumed.album_id) == (GroupState.ACTIVE, "a")
    assert store.transition_group(GID, GroupState.LEFT).state is GroupState.LEFT
    with pytest.raises(InvalidTransition):
        store.transition_group(GID, GroupState.ACTIVE, album_id="a")
    with pytest.raises(KeyError):
        store.transition_group("group.nope", GroupState.LEFT)


def test_decline_invited(store: Store) -> None:
    store.sync_groups([observed(member=False)])
    assert store.transition_group(GID, GroupState.LEFT).state is GroupState.LEFT


def test_groups_filter(store: Store) -> None:
    store.sync_groups([observed(), observed(member=False, gid="group.ZGVm", name="Other")])
    assert [g.id for g in store.groups([GroupState.INVITED])] == ["group.ZGVm"]
    assert len(store.groups()) == 2


# -- jobs -----------------------------------------------------------------------


def test_enqueue_is_idempotent(store: Store) -> None:
    active_group(store)
    assert store.enqueue([new_job("a"), new_job("b")], now=100) == 2
    assert store.enqueue([new_job("a"), new_job("b"), new_job("c")], now=200) == 1
    assert store.attachment_ids() == {"a", "b", "c"}


def test_reused_attachment_id_is_a_new_job_per_message(store: Store) -> None:
    active_group(store)
    assert store.enqueue([new_job("gif", ts=1000)], now=100) == 1
    assert store.enqueue([new_job("gif", ts=2000)], now=101) == 1  # re-sent later
    assert store.enqueue([new_job("gif", ts=1000, sender=OTHER)], now=102) == 1  # forwarded
    assert store.enqueue([new_job("gif", ts=2000)], now=103) == 0  # replay
    assert len(store.jobs([JobState.PENDING])) == 3


def test_has_unfinished_job(store: Store) -> None:
    active_group(store)
    store.enqueue([new_job("gif", ts=1000), new_job("gif", ts=2000)], now=100)
    first, second = sorted(store.jobs([JobState.PENDING]), key=lambda j: j.id)
    assert store.has_unfinished_job("gif")
    assert store.has_unfinished_job("gif", except_job=first.id)
    assert not store.has_unfinished_job("other")
    store.mark_held(second.id, "album gone", now=101)
    assert store.has_unfinished_job("gif", except_job=first.id)  # held keeps it
    store.mark_failed(second.id, "boom", now=102)
    assert not store.has_unfinished_job("gif", except_job=first.id)
    store.mark_done(first.id, "asset-1", now=103)
    assert not store.has_unfinished_job("gif")  # done and failed jobs don't need it


def test_next_pending_oldest_first_and_backoff(store: Store) -> None:
    active_group(store)
    store.enqueue([new_job("a"), new_job("b")], now=100)
    first = store.next_pending_job(now=100)
    assert first is not None
    assert first.attachment_id == "a"
    assert first.state is JobState.PENDING
    assert first.album_id == "album-1"
    due = store.schedule_retry(first.id, "immich down", now=100)
    assert due == 100 + backoff_ms(1)
    nxt = store.next_pending_job(now=100)
    assert nxt is not None
    assert nxt.attachment_id == "b"
    store.mark_done(nxt.id, "asset-b", now=101)
    assert store.next_pending_job(now=101) is None
    assert store.next_attempt_due() == due
    again = store.next_pending_job(now=due)
    assert again is not None
    assert again.attachment_id == "a"
    assert (again.attempts, again.last_error) == (1, "immich down")
    assert store.oldest_pending_created_at() == 100


def test_mark_done_updates_group_last_upload(store: Store) -> None:
    active_group(store)
    store.enqueue([new_job("a")], now=100)
    job = store.next_pending_job(now=100)
    assert job is not None
    store.mark_done(job.id, "asset-a", now=150)
    done = store.job(job.id)
    assert done is not None
    assert (done.state, done.asset_id) == (JobState.DONE, "asset-a")
    g = store.group(GID)
    assert g is not None
    assert g.last_upload_at == 150


def test_mark_uploaded_and_done_with_warning(store: Store) -> None:
    active_group(store)
    store.enqueue([new_job("a")], now=100)
    job = store.next_pending_job(now=100)
    assert job is not None
    assert job.uploaded_at is None
    store.mark_uploaded(job.id, "asset-a", now=120)
    up = store.job(job.id)
    assert up is not None
    assert (up.state, up.asset_id, up.uploaded_at) == (JobState.PENDING, "asset-a", 120)
    store.mark_done(job.id, "asset-a", warning="description not set: HTTP 403", now=150)
    done = store.job(job.id)
    assert done is not None
    assert (done.state, done.last_error) == (JobState.DONE, "description not set: HTTP 403")
    with pytest.raises(KeyError):
        store.mark_uploaded(999, "x")


def test_held_flags_group_and_retry_uses_new_album(store: Store) -> None:
    active_group(store)
    store.enqueue([new_job("a")], now=100)
    job = store.next_pending_job(now=100)
    assert job is not None
    store.mark_held(job.id, "album add: 400", asset_id="asset-a", now=110)
    g = store.group(GID)
    assert g is not None
    assert g.album_unavailable
    assert [j.id for j in store.jobs([JobState.HELD])] == [job.id]
    store.set_group_album(GID, "album-2")
    g = store.group(GID)
    assert g is not None
    assert not g.album_unavailable
    assert g.album_id == "album-2"
    store.retry_job(job.id, now=120)
    retried = store.next_pending_job(now=120)
    assert retried is not None
    assert (retried.id, retried.album_id, retried.asset_id) == (job.id, "album-2", "asset-a")
    with pytest.raises(InvalidTransition):
        store.retry_job(job.id)


def test_failed_is_retryable_trashed_is_final(store: Store) -> None:
    active_group(store)
    store.enqueue([new_job("a"), new_job("b")], now=100)
    a, b = store.jobs([JobState.PENDING])[::-1]
    store.mark_trashed(a.id)
    store.mark_failed(b.id, "415 unsupported")
    states = {j.attachment_id: j.state for j in store.jobs(list(JobState))}
    assert states == {"a": JobState.TRASHED, "b": JobState.FAILED}
    with pytest.raises(InvalidTransition):
        store.retry_job(a.id)
    store.retry_job(b.id)
    states = {j.attachment_id: j.state for j in store.jobs(list(JobState))}
    assert states == {"a": JobState.TRASHED, "b": JobState.PENDING}


def test_dismiss_only_failed_and_it_is_final(store: Store) -> None:
    active_group(store)
    store.enqueue([new_job(a, ts=1) for a in ("f", "h", "t", "d", "p")], now=100)
    jobs = {j.attachment_id: j.id for j in store.jobs([JobState.PENDING])}
    store.mark_failed(jobs["f"], "415 unsupported")
    store.mark_held(jobs["h"], "400")
    store.mark_trashed(jobs["t"])
    store.mark_done(jobs["d"], "x")
    for key in ("h", "t", "d", "p"):
        with pytest.raises(InvalidTransition):
            store.dismiss_job(jobs[key])
    with pytest.raises(InvalidTransition):
        store.dismiss_job(999)
    store.dismiss_job(jobs["f"], now=200)
    job = store.job(jobs["f"])
    assert job is not None
    assert (job.state, job.last_error, job.updated_at) == (
        JobState.DISMISSED,
        "415 unsupported",
        200,
    )
    with pytest.raises(InvalidTransition):
        store.retry_job(jobs["f"])  # never retried
    with pytest.raises(InvalidTransition):
        store.dismiss_job(jobs["f"])
    assert not store.has_unfinished_job("f")  # doesn't protect its attachment
    for key in ("h", "t", "p"):  # the rest of the message completes...
        store._db.execute("UPDATE jobs SET state = 'done' WHERE id = ?", (jobs[key],))
    assert not store.message_needs_receipt(SENDER, 1)  # ...still no receipt
    assert store.messages_needing_receipt() == []


def test_mark_unknown_job(store: Store) -> None:
    with pytest.raises(KeyError):
        store.mark_done(999, None)


# -- read receipts --------------------------------------------------------------


def test_receipt_only_when_whole_message_done(store: Store) -> None:
    active_group(store)
    store.enqueue([new_job("a", ts=1), new_job("b", ts=1)])
    store.enqueue([new_job("c", ts=2)])
    jobs = {j.attachment_id: j for j in store.jobs([JobState.PENDING])}
    assert not store.message_needs_receipt(SENDER, 1)
    store.mark_done(jobs["a"].id, "x")
    assert not store.message_needs_receipt(SENDER, 1)
    store.mark_held(jobs["b"].id, "400")
    assert not store.message_needs_receipt(SENDER, 1)
    store.retry_job(jobs["b"].id)
    store.mark_done(jobs["b"].id, "y")
    assert store.message_needs_receipt(SENDER, 1)
    assert not store.message_needs_receipt(SENDER, 2)
    store.mark_receipt_sent(SENDER, 1)
    assert not store.message_needs_receipt(SENDER, 1)
    assert all(j.receipt_sent for j in store.jobs([JobState.DONE]))


def test_receipt_never_for_trashed_or_other_sender(store: Store) -> None:
    active_group(store)
    other = "ffffffff-4e5f-6071-8293-a4b5c6d7e8f9"
    store.enqueue([new_job("a", ts=1), new_job("b", ts=1, sender=other)])
    a = next(j for j in store.jobs([JobState.PENDING]) if j.attachment_id == "a")
    b = next(j for j in store.jobs([JobState.PENDING]) if j.attachment_id == "b")
    store.mark_done(a.id, "x")
    store.mark_trashed(b.id)
    assert store.message_needs_receipt(SENDER, 1)
    assert not store.message_needs_receipt(other, 1)
    assert not store.message_needs_receipt(SENDER, 999)


# -- audit, login throttle, last envelope ------------------------------------------


def test_audit_log(store: Store) -> None:
    store.audit("admin", "profile_name", "SMA Bot", now=1)
    store.audit("admin", "username", "sma.01", now=2)
    assert [(e.action, e.detail) for e in store.audit_log()] == [
        ("username", "sma.01"),
        ("profile_name", "SMA Bot"),
    ]


def test_login_throttle(store: Store) -> None:
    for _ in range(LOGIN_MAX_FAILURES - 1):
        assert not store.record_login_failure(now=0)
    assert not store.login_locked(now=0)
    assert store.record_login_failure(now=0)
    assert store.login_locked(now=LOGIN_LOCK_MS - 1)
    assert not store.login_locked(now=LOGIN_LOCK_MS)
    store.record_login_failure(now=0)
    store.reset_login_failures()
    for _ in range(LOGIN_MAX_FAILURES - 1):
        assert not store.record_login_failure(now=0)


def test_last_envelope(store: Store) -> None:
    assert store.last_envelope_at() is None
    store.record_envelope(now=42)
    assert store.last_envelope_at() == 42


def test_messages_needing_receipt(store: Store) -> None:
    store.sync_groups([observed()])
    store.enqueue(
        [
            NewJob("a1", GID, "alb", SENDER, 1, "image/jpeg"),
            NewJob("a2", GID, "alb", SENDER, 1, "image/jpeg"),
            NewJob("b1", GID, "alb", SENDER, 2, "image/jpeg"),
        ]
    )
    ids = {j.attachment_id: j.id for j in store.jobs([JobState.PENDING])}
    assert store.messages_needing_receipt() == []
    store.mark_done(ids["a1"], "x")
    store.mark_done(ids["b1"], "y")
    assert store.messages_needing_receipt() == [(SENDER, 2)]
    store.mark_done(ids["a2"], "z")
    assert store.messages_needing_receipt() == [(SENDER, 1), (SENDER, 2)]
    store.mark_receipt_sent(SENDER, 1)
    assert store.messages_needing_receipt() == [(SENDER, 2)]


def test_refused_receipt_is_not_owed_again(store: Store) -> None:
    store.sync_groups([observed()])
    store.enqueue([NewJob("a1", GID, "alb", SENDER, 1, "image/jpeg")])
    (job,) = store.jobs([JobState.PENDING])
    store.mark_done(job.id, "x")
    assert store.messages_needing_receipt() == [(SENDER, 1)]
    store.mark_receipt_failed(SENDER, 1, "HTTP 400 from POST /v1/receipts/x", now=7)
    assert store.messages_needing_receipt() == []
    assert not store.message_needs_receipt(SENDER, 1)
    j = store.job(job.id)
    assert j is not None
    assert (j.receipt_sent, j.receipt_error) == (False, "HTTP 400 from POST /v1/receipts/x")
    (entry,) = store.audit_log()
    assert (entry.actor, entry.action) == ("uploader", "receipt_failed")


def test_delete_setting(store: Store) -> None:
    store.set_setting(Setting.IMMICH_USER_ID, "u")
    store.delete_setting(Setting.IMMICH_USER_ID)
    assert store.get_setting(Setting.IMMICH_USER_ID) is None
