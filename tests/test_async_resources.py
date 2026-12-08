from __future__ import annotations

import asyncio
import time
from types import SimpleNamespace

import pytest

from tenki_sandbox import (
    AsyncClient,
    SnapshotFailedError,
    SnapshotNotDurableError,
    SnapshotNotFoundError,
    SnapshotWaitTimeoutError,
    VolumeNotFoundError,
)
from tenki_sandbox._pb import pb

from _async_fakes import FakeControlRPC, FakeRPCError


def _vol(state=pb.VOLUME_STATE_AVAILABLE) -> pb.Volume:
    return pb.Volume(id="vol-1", workspace_id="ws-1", name="cache", size_bytes=1024, state=state)


class VolumeRPC(FakeControlRPC):
    def __init__(self, states):
        super().__init__()
        self._states = iter(states)

    async def create_volume(self, req):
        self._record("create_volume", req)
        return pb.CreateVolumeResponse(volume=_vol())

    async def get_volume(self, req):
        return pb.GetVolumeResponse(volume=_vol(state=next(self._states)))


async def test_async_volume_create():
    rpc = VolumeRPC([])
    vol = await AsyncClient(rpc=rpc).volumes.create(workspace_id="ws-1", name="cache", size_bytes=1024)
    assert vol.id == "vol-1"
    assert rpc.requests["create_volume"][-1].name == "cache"


async def test_async_volume_wait_ready_polls():
    rpc = VolumeRPC(
        [pb.VOLUME_STATE_UNSPECIFIED, pb.VOLUME_STATE_UNSPECIFIED, pb.VOLUME_STATE_AVAILABLE]
    )
    vol = await AsyncClient(rpc=rpc).volumes.wait_ready("vol-1", timeout=10)
    assert vol.state == "AVAILABLE"


async def test_async_volume_wait_ready_deleted_raises():
    rpc = VolumeRPC([pb.VOLUME_STATE_DELETED])
    with pytest.raises(VolumeNotFoundError):
        await AsyncClient(rpc=rpc).volumes.wait_ready("vol-1", timeout=5)


async def test_async_volume_wait_ready_timeout():
    rpc = VolumeRPC([pb.VOLUME_STATE_UNSPECIFIED] * 100)
    with pytest.raises(TimeoutError, match="vol-1"):
        await AsyncClient(rpc=rpc).volumes.wait_ready("vol-1", timeout=0.01)


async def test_async_snapshot_update_normalizes_tags():
    rpc = FakeControlRPC()
    await AsyncClient(rpc=rpc).snapshots.update("snap-1", tags=["  Prod ", "EU", "  "])
    req = rpc.requests["update_snapshot"][-1]
    assert list(req.tags) == ["prod", "eu"]
    assert req.clear_tags is False


async def test_async_snapshot_create_async_sets_dispatch_flag():
    rpc = FakeControlRPC()
    snapshot = await AsyncClient(rpc=rpc).snapshots.create_async("session-1")

    assert snapshot.id == "snap-1"
    assert getattr(rpc.requests["create_snapshot"][-1], "async") is True


async def test_async_snapshot_create_and_wait_submits_async():
    class SnapshotRPC(FakeControlRPC):
        async def get_snapshot(self, req):
            self._record("get_snapshot", req)
            return pb.GetSnapshotResponse(
                snapshot=pb.Snapshot(
                    id=req.snapshot_id,
                    session_id="session-1",
                    state=pb.SNAPSHOT_STATE_READY,
                )
            )

    rpc = SnapshotRPC()
    snapshot = await AsyncClient(rpc=rpc).snapshots.create_and_wait(
        "session-1", timeout=5
    )

    assert getattr(rpc.requests["create_snapshot"][-1], "async") is True
    assert snapshot.id == "snap-1"
    assert snapshot.state == "READY"


async def test_async_snapshot_wait_ready_reports_failure_reason():
    class FailedSnapshotRPC(FakeControlRPC):
        async def get_snapshot(self, req):
            return pb.GetSnapshotResponse(
                snapshot=pb.Snapshot(
                    id=req.snapshot_id,
                    state=pb.SNAPSHOT_STATE_FAILED,
                    failure_reason="rootfs capture failed",
                )
            )

    with pytest.raises(SnapshotFailedError, match="rootfs capture failed") as excinfo:
        await AsyncClient(rpc=FailedSnapshotRPC()).snapshots.wait_ready(
            "snap-1", timeout=5
        )
    assert excinfo.value.failure_reason == "rootfs capture failed"
    assert isinstance(excinfo.value, RuntimeError)


async def test_async_snapshot_wait_ready_timeout_explains_how_to_keep_waiting():
    class CreatingSnapshotRPC(FakeControlRPC):
        async def get_snapshot(self, req):
            return pb.GetSnapshotResponse(
                snapshot=pb.Snapshot(
                    id=req.snapshot_id, state=pb.SNAPSHOT_STATE_CREATING
                )
            )

    with pytest.raises(
        SnapshotWaitTimeoutError, match=r"wait_ready\('snap-1'\)"
    ) as excinfo:
        await AsyncClient(rpc=CreatingSnapshotRPC()).snapshots.wait_ready(
            "snap-1", timeout=0.01
        )
    assert isinstance(excinfo.value, TimeoutError)


async def test_async_snapshot_wait_ready_notices_readiness_within_one_short_poll(
    monkeypatch,
):
    from tenki_sandbox.aio import resources

    now = 0.0
    sleeps = []
    real_sleep = asyncio.sleep

    async def fake_sleep(seconds):
        nonlocal now
        sleeps.append(seconds)
        now += seconds
        await real_sleep(0)

    monkeypatch.setattr(resources, "time", SimpleNamespace(monotonic=lambda: now))
    monkeypatch.setattr(asyncio, "sleep", fake_sleep)
    ready_at = 1.05

    class BecomesReadyRPC(FakeControlRPC):
        async def get_snapshot(self, req):
            state = (
                pb.SNAPSHOT_STATE_READY
                if now >= ready_at
                else pb.SNAPSHOT_STATE_CREATING
            )
            return pb.GetSnapshotResponse(
                snapshot=pb.Snapshot(id=req.snapshot_id, state=state)
            )

    await AsyncClient(rpc=BecomesReadyRPC()).snapshots.wait_ready("snap-1", timeout=30)
    assert set(sleeps) == {0.1}
    assert now - ready_at <= 0.1 + 1e-9


def _durability_rpc(**fields):
    class DurabilityRPC(FakeControlRPC):
        async def get_snapshot(self, req):
            return pb.GetSnapshotResponse(
                snapshot=pb.Snapshot(id=req.snapshot_id, **fields)
            )

    return DurabilityRPC()


async def test_async_snapshot_wait_durable_returns_when_durable():
    rpc = _durability_rpc(
        state=pb.SNAPSHOT_STATE_READY,
        durability_state=pb.SNAPSHOT_DURABILITY_STATE_DURABLE,
    )
    snap = await AsyncClient(rpc=rpc).snapshots.wait_durable("snap-1", timeout=5)
    assert snap.durability_state == "DURABLE"


async def test_async_snapshot_wait_durable_raises_on_propagation_failed():
    rpc = _durability_rpc(
        state=pb.SNAPSHOT_STATE_READY,
        durability_state=pb.SNAPSHOT_DURABILITY_STATE_PROPAGATION_FAILED,
    )
    with pytest.raises(SnapshotNotDurableError):
        await AsyncClient(rpc=rpc).snapshots.wait_durable("snap-1", timeout=5)


async def test_async_snapshot_wait_durable_raises_on_unspecified_ready():
    rpc = _durability_rpc(
        state=pb.SNAPSHOT_STATE_READY,
        durability_state=pb.SNAPSHOT_DURABILITY_STATE_UNSPECIFIED,
    )
    with pytest.raises(SnapshotNotDurableError, match="unspecified"):
        await AsyncClient(rpc=rpc).snapshots.wait_durable("snap-1", timeout=5)


async def test_async_snapshot_wait_durable_reports_failure_reason():
    rpc = _durability_rpc(
        state=pb.SNAPSHOT_STATE_FAILED,
        durability_state=pb.SNAPSHOT_DURABILITY_STATE_LOCAL_READY,
        failure_reason="disk full",
    )
    with pytest.raises(SnapshotFailedError, match="disk full") as excinfo:
        await AsyncClient(rpc=rpc).snapshots.wait_durable("snap-1", timeout=5)
    assert excinfo.value.failure_reason == "disk full"
    assert isinstance(excinfo.value, RuntimeError)


class UploadSnapshotRPC(FakeControlRPC):
    """Answers each get with the next of `answers`, then with a DURABLE snapshot."""

    def __init__(self, *answers):
        super().__init__()
        self.answers = list(answers)

    async def get_snapshot(self, req):
        self._record("get_snapshot", req)
        fields = (
            self.answers.pop(0)
            if self.answers
            else dict(
                state=pb.SNAPSHOT_STATE_READY,
                durability_state=pb.SNAPSHOT_DURABILITY_STATE_DURABLE,
            )
        )
        return pb.GetSnapshotResponse(
            snapshot=pb.Snapshot(id=req.snapshot_id, **fields)
        )


async def test_async_snapshot_wait_durable_waits_through_the_upload(monkeypatch):
    real_sleep = asyncio.sleep
    monkeypatch.setattr(asyncio, "sleep", lambda _seconds: real_sleep(0))
    rpc = UploadSnapshotRPC(
        dict(
            state=pb.SNAPSHOT_STATE_READY,
            durability_state=pb.SNAPSHOT_DURABILITY_STATE_LOCAL_READY,
        ),
        dict(
            state=pb.SNAPSHOT_STATE_READY,
            durability_state=pb.SNAPSHOT_DURABILITY_STATE_DURABLE_CEPH,
        ),
    )
    snap = await AsyncClient(rpc=rpc).snapshots.wait_durable("snap-1", timeout=30)
    assert snap.durability_state == "DURABLE"
    assert len(rpc.requests["get_snapshot"]) == 3


@pytest.mark.parametrize(
    ("answer", "error", "match"),
    [
        pytest.param(
            dict(
                state=pb.SNAPSHOT_STATE_READY,
                durability_state=pb.SNAPSHOT_DURABILITY_STATE_DURABLE_CEPH,
                propagation_error="r2 upload: access denied",
            ),
            SnapshotNotDurableError,
            "upload failed: r2 upload: access denied",
            id="upload-failed-on-cluster-storage",
        ),
        pytest.param(
            dict(
                state=pb.SNAPSHOT_STATE_FAILED,
                durability_state=pb.SNAPSHOT_DURABILITY_STATE_PROPAGATION_FAILED,
                failure_reason="disk full",
            ),
            SnapshotFailedError,
            "disk full",
            id="failed-snapshot-with-failed-upload",
        ),
        pytest.param(
            dict(
                state=pb.SNAPSHOT_STATE_DELETING,
                durability_state=pb.SNAPSHOT_DURABILITY_STATE_DURABLE,
            ),
            SnapshotNotFoundError,
            None,
            id="deleting-durable-snapshot",
        ),
        pytest.param(
            dict(
                state=pb.SNAPSHOT_STATE_DELETED,
                durability_state=pb.SNAPSHOT_DURABILITY_STATE_DURABLE,
            ),
            SnapshotNotFoundError,
            None,
            id="deleted-durable-snapshot",
        ),
    ],
)
async def test_async_snapshot_wait_durable_stops_on_first_poll(
    monkeypatch, answer, error, match
):
    real_sleep = asyncio.sleep
    monkeypatch.setattr(asyncio, "sleep", lambda _seconds: real_sleep(0))
    rpc = UploadSnapshotRPC(answer)
    with pytest.raises(error, match=match):
        await AsyncClient(rpc=rpc).snapshots.wait_durable("snap-1", timeout=30)
    assert len(rpc.requests["get_snapshot"]) == 1


async def test_async_snapshot_wait_durable_timeout_explains_how_to_keep_waiting(monkeypatch):
    real_sleep = asyncio.sleep
    monkeypatch.setattr(asyncio, "sleep", lambda _seconds: real_sleep(0))
    rpc = _durability_rpc(
        state=pb.SNAPSHOT_STATE_READY,
        durability_state=pb.SNAPSHOT_DURABILITY_STATE_DURABLE_CEPH,
    )
    with pytest.raises(
        SnapshotWaitTimeoutError, match=r"wait_durable\('snap-1'\)"
    ) as excinfo:
        await AsyncClient(rpc=rpc).snapshots.wait_durable("snap-1", timeout=0.01)
    assert isinstance(excinfo.value, TimeoutError)


async def test_async_snapshot_exposes_propagation_error():
    rpc = _durability_rpc(
        state=pb.SNAPSHOT_STATE_READY,
        durability_state=pb.SNAPSHOT_DURABILITY_STATE_DURABLE_CEPH,
        propagation_error="r2 upload: access denied",
    )
    snap = await AsyncClient(rpc=rpc).snapshots.get("snap-1")
    assert snap.propagation_error == "r2 upload: access denied"


async def test_async_template_build_forwards_environment_and_secrets():
    rpc = FakeControlRPC()
    build_env = {"NODE_ENV": "production"}
    build_secrets = {"GIT_TOKEN": "token", "NPM_TOKEN": "npm"}

    build = await AsyncClient(rpc=rpc).templates.build(
        "template-1", build_env=build_env, build_secrets=build_secrets
    )
    build_env["NODE_ENV"] = "mutated"
    build_secrets["GIT_TOKEN"] = "mutated"

    assert build.state == "READY"
    assert dict(rpc.requests["build_template"][-1].build_env) == {
        "NODE_ENV": "production"
    }
    assert dict(rpc.requests["build_template"][-1].build_secrets) == {
        "GIT_TOKEN": "token",
        "NPM_TOKEN": "npm",
    }


class LaggingReplicaSnapshotRPC(FakeControlRPC):
    """Answers NOT_FOUND for the first `misses` gets, like a replica that has not caught up."""

    def __init__(self, misses):
        super().__init__()
        self.misses = misses
        self.gets = 0

    async def get_snapshot(self, req):
        self.gets += 1
        if self.misses is None or self.gets <= self.misses:
            raise FakeRPCError("NOT_FOUND", "snapshot not found")
        return pb.GetSnapshotResponse(
            snapshot=pb.Snapshot(
                id=req.snapshot_id,
                state=pb.SNAPSHOT_STATE_READY,
                durability_state=pb.SNAPSHOT_DURABILITY_STATE_DURABLE,
            )
        )


@pytest.mark.parametrize("wait", ["wait_ready", "wait_durable"])
async def test_async_snapshot_waits_retry_not_found_right_after_create(monkeypatch, wait):
    real_sleep = asyncio.sleep
    monkeypatch.setattr(asyncio, "sleep", lambda _seconds: real_sleep(0))
    rpc = LaggingReplicaSnapshotRPC(misses=2)
    snap = await getattr(AsyncClient(rpc=rpc).snapshots, wait)("snap-1", timeout=30)
    assert snap.id == "snap-1"
    assert rpc.gets == 3


@pytest.mark.parametrize("wait", ["wait_ready", "wait_durable"])
async def test_async_snapshot_waits_fail_on_not_found_after_the_grace(monkeypatch, wait):
    from tenki_sandbox import constants

    real_sleep = asyncio.sleep
    monkeypatch.setattr(constants, "SNAPSHOT_NOT_FOUND_GRACE", 0.2)
    monkeypatch.setattr(asyncio, "sleep", lambda _seconds: real_sleep(0.05))
    started = time.monotonic()
    with pytest.raises(SnapshotNotFoundError):
        await getattr(AsyncClient(rpc=LaggingReplicaSnapshotRPC(misses=None)).snapshots, wait)(
            "snap-missing", timeout=30
        )
    assert 0.2 <= time.monotonic() - started < 5
