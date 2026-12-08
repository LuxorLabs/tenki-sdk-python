from __future__ import annotations

import time
from datetime import datetime, timezone
from types import SimpleNamespace

import pytest
from google.protobuf.timestamp_pb2 import Timestamp

from tenki_sandbox import (
    Client,
    SnapshotFailedError,
    SnapshotNotDurableError,
    SnapshotNotFoundError,
    SnapshotWaitTimeoutError,
)
from tenki_sandbox._pb import pb


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------


def _snap(
    snapshot_id="snap-1",
    session_id="sess-1",
    state=pb.SNAPSHOT_STATE_READY,
    durability_state=pb.SNAPSHOT_DURABILITY_STATE_DURABLE,
    name=None,
    failure_reason="",
    raw_image_available=False,
    propagation_error="",
) -> pb.Snapshot:
    s = pb.Snapshot(
        id=snapshot_id,
        session_id=session_id,
        state=state,
        failure_reason=failure_reason,
        durability_state=durability_state,
        raw_image_available=raw_image_available,
        propagation_error=propagation_error,
    )
    if name is not None:
        s.name = name
    return s


class FakeRPC:
    def __init__(self, snapshots=None):
        self._snapshots = snapshots or []
        self.list_session_req = None
        self.list_workspace_req = None
        self.list_dangling_req = None
        self.update_req = None
        self.download_url_req = None
        self._get_snap = None
        self.create_req = None

    def list_session_snapshots(self, req):
        self.list_session_req = req
        return pb.ListSessionSnapshotsResponse(snapshots=self._snapshots)

    def list_workspace_snapshots(self, req):
        self.list_workspace_req = req
        return pb.ListWorkspaceSnapshotsResponse(snapshots=self._snapshots)

    def list_dangling_snapshots(self, req):
        self.list_dangling_req = req
        return pb.ListDanglingSnapshotsResponse(snapshots=self._snapshots)

    def update_snapshot(self, req):
        self.update_req = req
        return pb.UpdateSnapshotResponse(snapshot=_snap(snapshot_id=req.snapshot_id))

    def create_snapshot(self, req):
        self.create_req = req
        return pb.CreateSnapshotResponse(
            snapshot=_snap(session_id=req.session_id, state=pb.SNAPSHOT_STATE_CREATING)
        )

    def get_snapshot(self, req):
        return pb.GetSnapshotResponse(snapshot=self._get_snap or _snap())

    def get_snapshot_download_url(self, req):
        self.download_url_req = req
        expires_at = Timestamp()
        expires_at.FromDatetime(datetime(2030, 1, 1, tzinfo=timezone.utc))
        return pb.GetSnapshotDownloadURLResponse(
            url="https://example.test/raw-image", expires_at=expires_at
        )


# ---------------------------------------------------------------------------
# list_session
# ---------------------------------------------------------------------------


def test_list_session_request_fields():
    snaps = [_snap("s1"), _snap("s2")]
    rpc = FakeRPC(snapshots=snaps)
    client = Client(rpc=rpc)
    result = client.snapshots.list_session("  sess-42  ")
    assert rpc.list_session_req.session_id == "sess-42"
    assert rpc.list_session_req.page_size == 100
    assert len(result) == 2
    assert result[0].id == "s1"


def test_list_session_returns_snapshots():
    rpc = FakeRPC(snapshots=[_snap(name="boot")])
    result = Client(rpc=rpc).snapshots.list_session("sess-1")
    assert result[0].name == "boot"


# ---------------------------------------------------------------------------
# list_workspace
# ---------------------------------------------------------------------------


def test_list_request_infers_workspace():
    rpc = FakeRPC(snapshots=[_snap()])
    Client(rpc=rpc).snapshots.list()
    assert rpc.list_workspace_req.workspace_id == ""
    assert rpc.list_workspace_req.page_size == 100


def test_list_request_accepts_explicit_service_token_workspace():
    rpc = FakeRPC(snapshots=[_snap()])
    Client(rpc=rpc).snapshots.list(workspace_id="  workspace-1  ")
    assert rpc.list_workspace_req.workspace_id == "workspace-1"


# ---------------------------------------------------------------------------
# list_dangling
# ---------------------------------------------------------------------------


def test_list_dangling_request_fields():
    rpc = FakeRPC(snapshots=[_snap("d1"), _snap("d2")])
    result = Client(rpc=rpc).snapshots.list_dangling()
    assert rpc.list_dangling_req.page_size == 100
    assert len(result) == 2


# ---------------------------------------------------------------------------
# update
# ---------------------------------------------------------------------------


def test_update_name():
    rpc = FakeRPC()
    Client(rpc=rpc).snapshots.update("snap-1", name="renamed")
    assert rpc.update_req.snapshot_id == "snap-1"
    assert rpc.update_req.name == "renamed"


def test_update_expires_at():
    rpc = FakeRPC()
    ts = datetime(2030, 1, 1, tzinfo=timezone.utc)
    Client(rpc=rpc).snapshots.update("snap-1", expires_at=ts)
    assert rpc.update_req.HasField("expires_at")
    assert not rpc.update_req.clear_expires_at


def test_update_clear_expires_at():
    rpc = FakeRPC()
    Client(rpc=rpc).snapshots.update("snap-1", clear_expires_at=True)
    assert rpc.update_req.clear_expires_at is True
    assert not rpc.update_req.HasField("expires_at")


def test_update_expires_at_and_clear_raises():
    rpc = FakeRPC()
    ts = datetime(2030, 1, 1, tzinfo=timezone.utc)
    with pytest.raises(ValueError, match="mutually exclusive"):
        Client(rpc=rpc).snapshots.update("snap-1", expires_at=ts, clear_expires_at=True)


def test_update_tags_set():
    rpc = FakeRPC()
    Client(rpc=rpc).snapshots.update("snap-1", tags=["a", "b"])
    assert list(rpc.update_req.tags) == ["a", "b"]
    assert not rpc.update_req.clear_tags


def test_update_tags_empty_clears():
    rpc = FakeRPC()
    Client(rpc=rpc).snapshots.update("snap-1", tags=[])
    assert rpc.update_req.clear_tags is True


def test_update_tags_none_not_touched():
    rpc = FakeRPC()
    Client(rpc=rpc).snapshots.update("snap-1", name="x")
    assert not rpc.update_req.clear_tags
    assert list(rpc.update_req.tags) == []


def test_update_strips_snapshot_id():
    rpc = FakeRPC()
    Client(rpc=rpc).snapshots.update("  snap-1  ", name="x")
    assert rpc.update_req.snapshot_id == "snap-1"


# ---------------------------------------------------------------------------
# wait_durable
# ---------------------------------------------------------------------------


def test_wait_durable_returns_when_durable():
    rpc = FakeRPC()
    rpc._get_snap = _snap(durability_state=pb.SNAPSHOT_DURABILITY_STATE_DURABLE)
    result = Client(rpc=rpc).snapshots.wait_durable("snap-1", timeout=5)
    assert result.durability_state == "DURABLE"


def test_wait_durable_raises_on_propagation_failed():
    rpc = FakeRPC()
    rpc._get_snap = _snap(
        durability_state=pb.SNAPSHOT_DURABILITY_STATE_PROPAGATION_FAILED
    )
    with pytest.raises(SnapshotNotDurableError):
        Client(rpc=rpc).snapshots.wait_durable("snap-1", timeout=5)


def test_wait_durable_raises_on_unspecified_ready():
    rpc = FakeRPC()
    rpc._get_snap = _snap(
        state=pb.SNAPSHOT_STATE_READY,
        durability_state=pb.SNAPSHOT_DURABILITY_STATE_UNSPECIFIED,
    )
    with pytest.raises(SnapshotNotDurableError, match="unspecified"):
        Client(rpc=rpc).snapshots.wait_durable("snap-1", timeout=5)


def test_wait_durable_raises_on_failed_state():
    rpc = FakeRPC()
    rpc._get_snap = _snap(
        state=pb.SNAPSHOT_STATE_FAILED,
        durability_state=pb.SNAPSHOT_DURABILITY_STATE_LOCAL_READY,
        failure_reason="disk full",
    )
    with pytest.raises(SnapshotFailedError, match="disk full") as excinfo:
        Client(rpc=rpc).snapshots.wait_durable("snap-1", timeout=5)
    assert excinfo.value.failure_reason == "disk full"
    assert isinstance(excinfo.value, RuntimeError)


def test_wait_durable_raises_on_deleted():
    rpc = FakeRPC()
    rpc._get_snap = _snap(
        state=pb.SNAPSHOT_STATE_DELETED,
        durability_state=pb.SNAPSHOT_DURABILITY_STATE_UNSPECIFIED,
    )
    with pytest.raises(SnapshotNotFoundError):
        Client(rpc=rpc).snapshots.wait_durable("snap-1", timeout=5)


class UploadRPC(FakeRPC):
    """Answers each get with the next of `answers`, then with a DURABLE snapshot."""

    def __init__(self, *answers):
        super().__init__()
        self.answers = list(answers)
        self.gets = 0

    def get_snapshot(self, req):
        self.gets += 1
        return pb.GetSnapshotResponse(
            snapshot=self.answers.pop(0) if self.answers else _snap()
        )


def test_wait_durable_waits_through_the_upload(monkeypatch):
    monkeypatch.setattr(time, "sleep", lambda _seconds: None)
    rpc = UploadRPC(
        _snap(durability_state=pb.SNAPSHOT_DURABILITY_STATE_LOCAL_READY),
        _snap(durability_state=pb.SNAPSHOT_DURABILITY_STATE_DURABLE_CEPH),
    )
    snap = Client(rpc=rpc).snapshots.wait_durable("snap-1", timeout=30)
    assert snap.durability_state == "DURABLE"
    assert rpc.gets == 3


@pytest.mark.parametrize(
    ("answer", "error", "match"),
    [
        pytest.param(
            _snap(
                durability_state=pb.SNAPSHOT_DURABILITY_STATE_DURABLE_CEPH,
                propagation_error="r2 upload: access denied",
            ),
            SnapshotNotDurableError,
            "upload failed: r2 upload: access denied",
            id="upload-failed-on-cluster-storage",
        ),
        pytest.param(
            _snap(
                state=pb.SNAPSHOT_STATE_FAILED,
                durability_state=pb.SNAPSHOT_DURABILITY_STATE_PROPAGATION_FAILED,
                failure_reason="disk full",
            ),
            SnapshotFailedError,
            "disk full",
            id="failed-snapshot-with-failed-upload",
        ),
        pytest.param(
            _snap(
                state=pb.SNAPSHOT_STATE_DELETING,
                durability_state=pb.SNAPSHOT_DURABILITY_STATE_DURABLE,
            ),
            SnapshotNotFoundError,
            None,
            id="deleting-durable-snapshot",
        ),
        pytest.param(
            _snap(
                state=pb.SNAPSHOT_STATE_DELETED,
                durability_state=pb.SNAPSHOT_DURABILITY_STATE_DURABLE,
            ),
            SnapshotNotFoundError,
            None,
            id="deleted-durable-snapshot",
        ),
    ],
)
def test_wait_durable_stops_on_first_poll(monkeypatch, answer, error, match):
    monkeypatch.setattr(time, "sleep", lambda _seconds: None)
    rpc = UploadRPC(answer)
    with pytest.raises(error, match=match):
        Client(rpc=rpc).snapshots.wait_durable("snap-1", timeout=30)
    assert rpc.gets == 1


def test_wait_durable_timeout_explains_how_to_keep_waiting(monkeypatch):
    monkeypatch.setattr(time, "sleep", lambda _seconds: None)
    rpc = FakeRPC()
    rpc._get_snap = _snap(
        state=pb.SNAPSHOT_STATE_READY,
        durability_state=pb.SNAPSHOT_DURABILITY_STATE_DURABLE_CEPH,
    )
    with pytest.raises(
        SnapshotWaitTimeoutError, match=r"wait_durable\('snap-1'\)"
    ) as excinfo:
        Client(rpc=rpc).snapshots.wait_durable("snap-1", timeout=0.01)
    assert isinstance(excinfo.value, TimeoutError)


def test_snapshot_exposes_propagation_error():
    rpc = FakeRPC()
    rpc._get_snap = _snap(
        durability_state=pb.SNAPSHOT_DURABILITY_STATE_DURABLE_CEPH,
        propagation_error="r2 upload: access denied",
    )
    snap = Client(rpc=rpc).snapshots.get("snap-1")
    assert snap.durability_state == "DURABLE_CEPH"
    assert snap.propagation_error == "r2 upload: access denied"


def test_wait_durable_model_fields():
    rpc = FakeRPC()
    rpc._get_snap = _snap(
        durability_state=pb.SNAPSHOT_DURABILITY_STATE_DURABLE,
    )
    snap = Client(rpc=rpc).snapshots.wait_durable("snap-1")
    assert snap.durability_state == "DURABLE"
    assert snap.type == "UNSPECIFIED"


def test_snapshot_raw_image_available_field():
    rpc = FakeRPC()
    rpc._get_snap = _snap(raw_image_available=True)
    snap = Client(rpc=rpc).snapshots.get("snap-1")
    assert snap.raw_image_available is True


def test_download_url_request_and_response():
    rpc = FakeRPC()
    result = Client(rpc=rpc).snapshots.download_url("  snap-1  ")
    assert rpc.download_url_req.snapshot_id == "snap-1"
    assert result.url == "https://example.test/raw-image"
    assert result.expires_at == datetime(2030, 1, 1, tzinfo=timezone.utc)


# ---------------------------------------------------------------------------
# Snapshot model new fields
# ---------------------------------------------------------------------------


def test_snapshot_model_new_fields():
    rpc = FakeRPC(
        snapshots=[
            pb.Snapshot(
                id="s1",
                session_id="sess-1",
                state=pb.SNAPSHOT_STATE_READY,
                durability_state=pb.SNAPSHOT_DURABILITY_STATE_LOCAL_READY,
                type=pb.SNAPSHOT_TYPE_USER,
                cpu_cores=2,
                memory_mb=4096,
                disk_size_gb=20,
                memory_bytes=1024 * 1024,
            )
        ]
    )
    snaps = Client(rpc=rpc).snapshots.list_session("sess-1")
    s = snaps[0]
    assert s.durability_state == "LOCAL_READY"
    assert s.type == "USER"
    assert s.cpu_cores == 2
    assert s.memory_mb == 4096
    assert s.disk_size_gb == 20
    assert s.memory_bytes == 1024 * 1024


def test_create_and_wait_submits_async():
    rpc = FakeRPC()
    snapshot = Client(rpc=rpc).snapshots.create_and_wait("sess-1", timeout=5)

    assert getattr(rpc.create_req, "async") is True
    assert snapshot.id == "snap-1"
    assert snapshot.state == "READY"


def test_wait_ready_reports_failure_reason():
    rpc = FakeRPC()
    rpc._get_snap = _snap(
        state=pb.SNAPSHOT_STATE_FAILED, failure_reason="rootfs capture failed"
    )

    with pytest.raises(SnapshotFailedError, match="rootfs capture failed") as excinfo:
        Client(rpc=rpc).snapshots.wait_ready("snap-1", timeout=5)
    assert excinfo.value.failure_reason == "rootfs capture failed"
    assert isinstance(excinfo.value, RuntimeError)


def test_wait_ready_timeout_explains_how_to_keep_waiting():
    rpc = FakeRPC()
    rpc._get_snap = _snap(state=pb.SNAPSHOT_STATE_CREATING)

    with pytest.raises(
        SnapshotWaitTimeoutError, match=r"wait_ready\('snap-1'\)"
    ) as excinfo:
        Client(rpc=rpc).snapshots.wait_ready("snap-1", timeout=0.01)
    assert isinstance(excinfo.value, TimeoutError)


class FakeClock:
    def __init__(self):
        self.now = 0.0
        self.sleeps = []

    def monotonic(self):
        return self.now

    def sleep(self, seconds):
        self.sleeps.append(seconds)
        self.now += seconds


class BecomesReadyRPC(FakeRPC):
    """Reports CREATING until the fake clock reaches `ready_at`, then READY."""

    def __init__(self, clock, ready_at):
        super().__init__()
        self.clock = clock
        self.ready_at = ready_at

    def get_snapshot(self, req):
        state = (
            pb.SNAPSHOT_STATE_READY
            if self.clock.now >= self.ready_at
            else pb.SNAPSHOT_STATE_CREATING
        )
        return pb.GetSnapshotResponse(snapshot=_snap(state=state))


@pytest.mark.parametrize(
    ("elapsed", "want"),
    [(0, 0.1), (2.999, 0.1), (3, 0.25), (14.999, 0.25), (15, 1.0), (60, 1.0)],
)
def test_snapshot_ready_poll_delay(elapsed, want):
    from tenki_sandbox import constants

    assert constants.snapshot_ready_poll_delay(elapsed) == want


def test_wait_ready_notices_readiness_within_one_short_poll(monkeypatch):
    from tenki_sandbox import resources

    clock = FakeClock()
    monkeypatch.setattr(
        resources, "time", SimpleNamespace(monotonic=clock.monotonic, sleep=clock.sleep)
    )
    ready_at = 1.05
    Client(rpc=BecomesReadyRPC(clock, ready_at)).snapshots.wait_ready(
        "snap-1", timeout=30
    )
    assert set(clock.sleeps) == {0.1}
    assert clock.now - ready_at <= 0.1 + 1e-9


# ---------------------------------------------------------------------------
# not found right after create (read replica lag)
# ---------------------------------------------------------------------------


real_sleep = time.sleep


class LaggingReplicaRPC(FakeRPC):
    """Answers "snapshot not found" for the first `misses` gets, like a replica that has not caught up."""

    def __init__(self, misses):
        super().__init__()
        self.misses = misses
        self.gets = 0

    def get_snapshot(self, req):
        self.gets += 1
        if self.misses is None or self.gets <= self.misses:
            raise SnapshotNotFoundError("snapshot not found")
        return super().get_snapshot(req)


def test_wait_ready_retries_not_found_right_after_create():
    rpc = LaggingReplicaRPC(misses=2)
    snap = Client(rpc=rpc).snapshots.wait_ready("snap-1", timeout=30)
    assert snap.id == "snap-1"
    assert rpc.gets == 3


def test_wait_durable_retries_not_found_right_after_create(monkeypatch):
    monkeypatch.setattr(time, "sleep", lambda _seconds: None)
    rpc = LaggingReplicaRPC(misses=2)
    snap = Client(rpc=rpc).snapshots.wait_durable("snap-1", timeout=30)
    assert snap.durability_state == "DURABLE"
    assert rpc.gets == 3


@pytest.mark.parametrize("wait", ["wait_ready", "wait_durable"])
def test_snapshot_waits_fail_on_not_found_after_the_grace(monkeypatch, wait):
    from tenki_sandbox import constants

    monkeypatch.setattr(constants, "SNAPSHOT_NOT_FOUND_GRACE", 0.2)
    monkeypatch.setattr(time, "sleep", lambda _seconds: real_sleep(0.05))
    rpc = LaggingReplicaRPC(misses=None)
    started = time.monotonic()
    with pytest.raises(SnapshotNotFoundError):
        getattr(Client(rpc=rpc).snapshots, wait)("snap-missing", timeout=30)
    assert 0.2 <= time.monotonic() - started < 5

