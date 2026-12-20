import base64
from collections.abc import AsyncIterator

import pytest

from sma.signal_client import Account, SignalClient, UsernameResult, rest_group_id
from sma.store import ObservedGroup
from tests.fake_signal_api import FakeSignalApi, running_fake

ACI = "0a1b2c3d-4e5f-6071-8293-a4b5c6d7e8f9"
ACI_HEX = ACI.replace("-", "").upper()


def test_rest_group_id() -> None:
    internal = "4UNGabc+/LUk="
    rid = rest_group_id(internal)
    assert rid.startswith("group.")
    assert base64.b64decode(rid.removeprefix("group.")).decode() == internal


@pytest.fixture
async def fake() -> AsyncIterator[FakeSignalApi]:
    async with running_fake() as f:
        yield f


@pytest.fixture
async def client(fake: FakeSignalApi) -> AsyncIterator[SignalClient]:
    c = SignalClient(fake.url + "/")
    yield c
    await c.aclose()


async def test_calls(fake: FakeSignalApi, client: SignalClient) -> None:
    gid = "group.YWJj+/=="
    assert await client.accounts() == [Account("", ACI)]
    assert await client.groups(ACI_HEX) == [ObservedGroup("group.YWJj", "abc", "Family", 2, True)]
    await client.join_group(ACI, gid)
    await client.quit_group(ACI, gid)
    assert await client.attachments() == ["a1", "a2"]
    assert await client.get_attachment("a1") == b"\xff\xd8bytes"
    assert await client.get_attachment("gone") is None
    await client.delete_attachment("a1")
    await client.delete_attachment("gone")  # 404 is fine
    await client.send_read_receipt(ACI, "sender-aci", 123)
    await client.set_profile_name(ACI, "Archive Bot")
    assert await client.set_username(ACI, "archive.42") == UsernameResult(
        "archive.42", "https://signal.me/#eu/x"
    )
    assert fake.requests == [
        ("GET", "/v1/accounts", {}),
        ("GET", f"/v1/groups/{ACI}", {}),
        ("POST", f"/v1/groups/{ACI}/{gid}/join", {}),
        ("POST", f"/v1/groups/{ACI}/{gid}/quit", {}),
        ("GET", "/v1/attachments", {}),
        ("GET", "/v1/attachments/a1", {}),
        ("GET", "/v1/attachments/gone", {}),
        ("DELETE", "/v1/attachments/a1", {}),
        ("DELETE", "/v1/attachments/gone", {}),
        (
            "POST",
            f"/v1/receipts/{ACI}",
            {"receipt_type": "read", "recipient": "sender-aci", "timestamp": 123},
        ),
        ("PUT", f"/v1/profiles/{ACI}", {"name": "Archive Bot"}),
        ("POST", f"/v1/accounts/{ACI}/username", {"username": "archive.42"}),
    ]


async def test_delete_error_raises(fake: FakeSignalApi, client: SignalClient) -> None:
    fake.fail_delete.add("x")
    with pytest.raises(Exception, match="500"):
        await client.delete_attachment("x")


async def test_receive_uses_dashed_aci(fake: FakeSignalApi, client: SignalClient) -> None:
    fake.send({"hello": 1})
    async with client.receive(ACI_HEX) as ws:
        assert await ws.receive_text() == '{"hello": 1}'
    assert fake.connections == [ACI]
