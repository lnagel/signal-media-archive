import asyncio
from collections.abc import AsyncIterator
from pathlib import Path
from typing import Any

import pytest

from sma.groups import Groups
from sma.immich_client import ImmichClient
from sma.signal_client import SignalClient
from sma.store import GroupState, InvalidTransition, Store
from tests.fake_immich import KEY, FakeImmich, running_immich
from tests.fake_signal_api import FakeSignalApi, running_fake

ACI = "0a1b2c3d-4e5f-6071-8293-a4b5c6d7e8f9"


def rest_group(gid: str, member: bool = True, name: str = "") -> dict[str, Any]:
    return {
        "id": f"group.{gid}",
        "internal_id": gid,
        "name": name or gid,
        "members": ["a", "b"],
        "member": member,
    }


class Harness:
    def __init__(self, store: Store, signal: FakeSignalApi, immich: FakeImmich) -> None:
        self.store = store
        self.signal = signal
        self.immich = immich
        self.signal_client = SignalClient(signal.url)
        self.immich_client = ImmichClient(immich.url, KEY)
        self.groups = Groups(self.signal_client, self.immich_client, store, ACI)

    def state(self, gid: str) -> GroupState:
        g = self.store.group(f"group.{gid}")
        assert g is not None
        return g.state

    @property
    def syncs(self) -> int:
        return len(self.signal.calls("GET", "/v1/groups/"))

    def actions(self) -> list[str]:
        return [
            p.rsplit("/", 1)[1]
            for m, p, _ in self.signal.requests
            if m == "POST" and "/v1/groups" in p
        ]


@pytest.fixture
async def h(tmp_path: Path) -> AsyncIterator[Harness]:
    store = Store(tmp_path / "sma.sqlite3")
    async with running_fake() as signal, running_immich() as immich:
        signal.groups = []
        harness = Harness(store, signal, immich)
        yield harness
        await harness.signal_client.aclose()
        await harness.immich_client.aclose()
    store.close()


async def test_sync_maps_rest_state(h: Harness) -> None:
    h.signal.groups = [rest_group("YQ", True, "Family"), rest_group("Yg", False)]
    await h.groups.sync()
    assert h.state("YQ") is GroupState.NEEDS_REVIEW
    assert h.state("Yg") is GroupState.INVITED
    g = h.store.group("group.YQ")
    assert g is not None
    assert (g.name, g.member_count, g.internal_id) == ("Family", 2, "YQ")

    h.store.transition_group("group.YQ", GroupState.ACTIVE, album_id="alb")
    await h.groups.sync()
    assert h.state("YQ") is GroupState.ACTIVE  # still a member: unchanged
    h.signal.groups[0]["member"] = False  # removed by the group admin
    await h.groups.sync()
    assert h.state("YQ") is GroupState.LEFT
    h.signal.groups[0]["member"] = True  # re-added
    await h.groups.sync()
    g = h.store.group("group.YQ")
    assert g is not None
    assert (g.state, g.previous_album_id) == (GroupState.NEEDS_REVIEW, "alb")


async def test_concurrent_syncs_are_serialised_and_coalesced(h: Harness) -> None:
    h.signal.groups = [rest_group("YQ")]
    await asyncio.gather(*(h.groups.sync() for _ in range(5)))
    assert h.syncs == 2  # the first run, plus one follow-up covering the other four
    await h.groups.sync()
    assert h.syncs == 3  # a later request always gets a fresh run


async def test_sync_error_propagates_and_next_call_retries(h: Harness) -> None:
    h.signal.fail_status[f"/v1/groups/{ACI}"] = 500
    with pytest.raises(Exception, match="500"):
        await h.groups.sync()
    h.signal.fail_status.clear()
    h.signal.groups = [rest_group("YQ")]
    await h.groups.sync()
    assert h.state("YQ") is GroupState.NEEDS_REVIEW


async def test_approve_needs_review_with_new_album(h: Harness) -> None:
    h.signal.groups = [rest_group("YQ", name="Family")]
    await h.groups.sync()
    g = await h.groups.approve("group.YQ", new_album_name="Family")
    assert g.state is GroupState.ACTIVE
    (album,) = h.immich.albums.values()
    assert (album.name, g.album_id) == ("Family", album.id)
    assert h.actions() == []  # already a member: no join
    assert h.syncs == 2  # synced after the action
    assert h.store.audit_log()[0].action == "approve"


async def test_approve_invited_joins_between_album_and_activation(h: Harness) -> None:
    h.signal.groups = [rest_group("YQ", member=False)]
    await h.groups.sync()
    assert h.state("YQ") is GroupState.INVITED
    existing = h.immich.add_album("Existing")
    g = await h.groups.approve("group.YQ", album_id=existing)
    assert (g.state, g.album_id) == (GroupState.ACTIVE, existing)
    assert h.actions() == ["join"]
    await h.groups.sync()
    assert h.state("YQ") is GroupState.ACTIVE  # now a member: stays active


async def test_invalid_action_makes_no_network_call(h: Harness) -> None:
    h.signal.groups = [rest_group("YQ")]
    await h.groups.sync()
    await h.groups.approve("group.YQ", album_id="alb")
    with pytest.raises(InvalidTransition):
        await h.groups.approve("group.YQ", new_album_name="Again")
    assert h.immich.albums == {}
    with pytest.raises(InvalidTransition):
        h.groups.resume("group.YQ")  # not paused
    with pytest.raises(KeyError):
        await h.groups.leave("group.nope")
    with pytest.raises(ValueError, match="pick an album"):
        await h.groups.change_album("group.YQ")
    assert h.actions() == []


async def test_decline_and_leave_quit(h: Harness) -> None:
    h.signal.groups = [rest_group("YQ"), rest_group("Yg", member=False)]
    await h.groups.sync()
    assert (await h.groups.decline("group.Yg")).state is GroupState.LEFT
    await h.groups.approve("group.YQ", album_id="alb")
    assert (await h.groups.leave("group.YQ")).state is GroupState.LEFT
    assert h.actions() == ["quit", "quit"]
    assert h.state("YQ") is GroupState.LEFT  # the follow-up sync sees member: false
    assert [e.action for e in h.store.audit_log()] == ["leave", "approve", "decline"]


async def test_failed_follow_up_sync_does_not_fail_the_action(h: Harness) -> None:
    h.signal.groups = [rest_group("YQ")]
    await h.groups.sync()
    h.signal.fail_status[f"/v1/groups/{ACI}"] = 500
    g = await h.groups.approve("group.YQ", album_id="alb")
    assert g.state is GroupState.ACTIVE


async def test_pause_resume_change_album(h: Harness) -> None:
    h.signal.groups = [rest_group("YQ")]
    await h.groups.sync()
    await h.groups.approve("group.YQ", album_id="alb")
    assert h.groups.pause("group.YQ").state is GroupState.PAUSED
    g = h.groups.resume("group.YQ")
    assert (g.state, g.album_id) == (GroupState.ACTIVE, "alb")
    await h.groups.change_album("group.YQ", new_album_name="New")
    (album,) = h.immich.albums.values()
    g2 = h.store.group("group.YQ")
    assert g2 is not None
    assert g2.album_id == album.id
