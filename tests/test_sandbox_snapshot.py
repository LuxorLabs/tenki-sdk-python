from __future__ import annotations

import pytest
from _async_fakes import FakeControlRPC

from tenki_sandbox import AsyncClient, Client
from tenki_sandbox._pb import pb
from tenki_sandbox.aio.resources import AsyncSnapshots
from tenki_sandbox.resources import Snapshots


class _RPC:
    def __init__(self):
        self.create_req = None

    def get_session(self, req):
        return pb.GetSessionResponse(
            session=pb.SandboxSession(
                id=req.session_id, state=pb.SESSION_STATE_RUNNING
            )
        )

    def create_snapshot(self, req):
        self.create_req = req
        return pb.CreateSnapshotResponse(
            snapshot=pb.Snapshot(
                id="snap-1",
                session_id=req.session_id,
                state=pb.SNAPSHOT_STATE_CREATING,
            )
        )


@pytest.fixture
def waits(monkeypatch):
    seen: list[tuple[str, float]] = []

    def wait_ready(self, snapshot_id, *, timeout=300):
        seen.append((snapshot_id, timeout))
        return "ready"

    async def async_wait_ready(self, snapshot_id, *, timeout=300):
        return wait_ready(self, snapshot_id, timeout=timeout)

    monkeypatch.setattr(Snapshots, "wait_ready", wait_ready)
    monkeypatch.setattr(AsyncSnapshots, "wait_ready", async_wait_ready)
    return seen


def test_snapshot_waits_with_the_default_timeout(waits):
    rpc = _RPC()

    result = Client(rpc=rpc).get("sess-1").snapshot(name="baseline")

    assert rpc.create_req.session_id == "sess-1"
    assert rpc.create_req.name == "baseline"
    assert getattr(rpc.create_req, "async") is True
    assert waits == [("snap-1", 300)]
    assert result == "ready"


def test_snapshot_bounds_the_wait_with_timeout(waits):
    Client(rpc=_RPC()).get("sess-1").snapshot(timeout=12)

    assert waits == [("snap-1", 12)]


def test_snapshot_without_wait_does_not_poll(waits):
    snapshot = Client(rpc=_RPC()).get("sess-1").snapshot(wait=False, timeout=12)

    assert waits == []
    assert snapshot.id == "snap-1"


async def test_async_snapshot_waits_with_the_default_timeout(waits):
    rpc = FakeControlRPC()
    sandbox = await AsyncClient(rpc=rpc).get("session-1")

    result = await sandbox.snapshot()

    assert getattr(rpc.requests["create_snapshot"][-1], "async") is True
    assert waits == [("snap-1", 300)]
    assert result == "ready"


async def test_async_snapshot_bounds_the_wait_with_timeout(waits):
    sandbox = await AsyncClient(rpc=FakeControlRPC()).get("session-1")

    await sandbox.snapshot(timeout=12)

    assert waits == [("snap-1", 12)]
