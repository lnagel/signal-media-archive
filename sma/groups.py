"""Groups: ``sync()`` against ``GET /v1/groups`` and the admin's group actions.

``sync()`` runs at startup, on ``UPDATE`` envelopes and messages from unknown
groups (receiver), on the Inbox's Refresh, and after approve, decline and
leave. Calls are serialised: while one runs, further callers wait and share a
single follow-up run that starts after their request (coalescing).

Admin actions do their network calls first (create album, join, quit) and then
change the DB in one short transaction; no transaction spans network I/O.
"""

import asyncio
import logging

from sma.immich_client import ImmichClient, owner_id
from sma.signal_client import SignalClient, log_failure
from sma.store import ADMIN_TRANSITIONS, Group, GroupState, InvalidTransition, Setting, Store

log = logging.getLogger(__name__)


class Groups:
    def __init__(self, signal: SignalClient, immich: ImmichClient, store: Store, aci: str) -> None:
        self._signal = signal
        self._immich = immich
        self._store = store
        self._aci = aci
        self._lock = asyncio.Lock()
        self._requested = 0  # sync requests made
        self._completed = 0  # requests answered by a finished run

    async def sync(self) -> None:
        """``GET /v1/groups/{aci}`` -> ``Store.sync_groups``, one run at a time."""
        self._requested += 1
        ticket = self._requested
        async with self._lock:
            if self._completed >= ticket:  # a run that started after our request finished
                return
            covers = self._requested
            observed = await self._signal.groups(self._aci)
            before = {g.id: g.state for g in self._store.groups()}
            self._store.sync_groups(observed)
            self._completed = covers
            log.info("groups: synced %d", len(observed))
            changes = [
                f"{g.id}: {before.get(g.id, 'new')} -> {g.state}"
                for g in self._store.groups()
                if before.get(g.id) is not g.state
            ]
            log.debug(
                "groups: sync: %d observed (%d member), %d known before; changes: %s",
                len(observed),
                sum(o.member for o in observed),
                len(before),
                changes or "none",
            )

    async def _sync_after_action(self) -> None:
        """The action itself succeeded; a failed follow-up sync is only logged."""
        try:
            await self.sync()
        except Exception as e:
            log_failure(log, "groups: sync after admin action", e)

    def _group(self, group_id: str, to: GroupState) -> Group:
        """The group, after checking ``to`` is allowed, before any network call."""
        group = self._store.group(group_id)
        if group is None:
            raise KeyError(group_id)
        if to not in ADMIN_TRANSITIONS[group.state]:
            raise InvalidTransition(f"{group_id}: {group.state} -> {to}")
        return group

    async def _album_id(self, album_id: str | None, new_album_name: str | None) -> str:
        if new_album_name is not None:
            album = await self._immich.create_album(new_album_name)
            if (me := owner_id(album)) is not None:  # the key's user created it: that's "me"
                self._store.set_setting(Setting.IMMICH_USER_ID, me)
            return album.id
        if album_id is None:
            raise ValueError("pick an album or create a new one")
        return album_id

    async def approve(
        self,
        group_id: str,
        *,
        album_id: str | None = None,
        new_album_name: str | None = None,
        actor: str = "admin",
    ) -> Group:
        """``needs_review``/``invited`` -> ``active``: album (create if new), join if invited."""
        group = self._group(group_id, GroupState.ACTIVE)
        album = await self._album_id(album_id, new_album_name)
        if group.state is GroupState.INVITED:
            await self._signal.join_group(self._aci, group_id)
        updated = self._store.transition_group(group_id, GroupState.ACTIVE, album_id=album)
        self._store.audit(actor, "approve", f"{group_id} album={album}")
        await self._sync_after_action()
        return updated

    async def _quit(self, group_id: str, action: str, actor: str) -> Group:
        self._group(group_id, GroupState.LEFT)
        await self._signal.quit_group(self._aci, group_id)
        updated = self._store.transition_group(group_id, GroupState.LEFT)
        self._store.audit(actor, action, group_id)
        await self._sync_after_action()
        return updated

    async def decline(self, group_id: str, *, actor: str = "admin") -> Group:
        """Inbox Decline: quit the group -> ``left``."""
        return await self._quit(group_id, "decline", actor)

    async def leave(self, group_id: str, *, actor: str = "admin") -> Group:
        """Groups page Leave (manual): quit the group -> ``left``."""
        return await self._quit(group_id, "leave", actor)

    def pause(self, group_id: str, *, actor: str = "admin") -> Group:
        updated = self._store.transition_group(group_id, GroupState.PAUSED)
        self._store.audit(actor, "pause", group_id)
        return updated

    def resume(self, group_id: str, *, actor: str = "admin") -> Group:
        """``paused`` -> ``active`` with the current album."""
        if self._group(group_id, GroupState.ACTIVE).state is not GroupState.PAUSED:
            raise InvalidTransition(f"{group_id}: only a paused group can be resumed")
        updated = self._store.transition_group(group_id, GroupState.ACTIVE)
        self._store.audit(actor, "resume", group_id)
        return updated

    async def change_album(
        self,
        group_id: str,
        *,
        album_id: str | None = None,
        new_album_name: str | None = None,
        actor: str = "admin",
    ) -> None:
        """Remap a group's album (creating it if new). Held jobs need a Retry afterwards."""
        if self._store.group(group_id) is None:
            raise KeyError(group_id)
        album = await self._album_id(album_id, new_album_name)
        self._store.set_group_album(group_id, album)
        self._store.audit(actor, "change_album", f"{group_id} album={album}")
