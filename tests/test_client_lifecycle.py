from __future__ import annotations

import asyncio
import dataclasses
import threading
from datetime import timedelta
from types import SimpleNamespace

import pytest
from _fakes import FakeClientRPC as FakeRPC
from _fakes import FakeClientRPCError as FakeRPCError
from _fakes import (
    FakeControlRPC,
    FakeDetailedRPCError,
    _prime_data_plane,
    session,
)
from _fakes import FakeClock
from _fakes import FakeRPCError as AsyncRPCError
from _fakes import client_session as _session
from _fakes import session as fake_session

from tenki_sandbox.aio import sandbox as aio_sandbox_module
from tenki_sandbox import (
    AsyncClient,
    AsyncSandbox,
    Client,
    CommandTimeoutError,
    PauseFailedError,
    PauseWaitCancelledError,
    PermissionDeniedError,
    ResumeFailedError,
    ResumeWaitCancelledError,
    ResumeWaitTimeoutError,
    SandboxError,
    SessionTerminatedError,
    SnapshotNotFoundError,
    UnavailableError,
    WaitReadyFailedError,
    VolumeDetachWaitTimeoutError,
)
from tenki_sandbox._pb import pb
from tenki_sandbox.aio.data_plane import _AsyncDataPlaneEndpointHints
from tenki_sandbox.client import build_create_session_request
from tenki_sandbox.models import VolumeMount


def test_sandbox_context_closes_unless_detached():
    rpc = FakeRPC()
    client = Client(rpc=rpc)

    with client.create(workspace_id="ws-1", wait=False) as sandbox:
        assert sandbox.id == "session-1"

    assert rpc.requests["terminate_session"][-1].session_id == "session-1"

    with client.create(workspace_id="ws-1", wait=False) as sandbox:
        sandbox.detach()

    assert len(rpc.requests["terminate_session"]) == 1


def test_pause_and_resume_reset_data_plane():
    rpc = FakeRPC()
    client = Client(rpc=rpc)
    sandbox = client.create(workspace_id="ws-1", wait=False)

    paused_credential, paused_rpc = _prime_data_plane(sandbox)
    rpc.get_states = [pb.SESSION_STATE_PAUSED]
    sandbox.pause()
    assert sandbox.state == "PAUSED"
    assert getattr(rpc.requests["pause_session"][-1], "async") is True
    assert len(rpc.requests["get_session"]) == 1
    assert paused_credential.stopped is True
    assert paused_rpc.closed is True
    assert sandbox._data_plane_credentials is None
    assert sandbox._data_plane_rpc is None
    assert sandbox._data_plane_verified is False

    sandbox.pause_async()
    assert sandbox.state == "PAUSING"
    assert getattr(rpc.requests["pause_session"][-1], "async") is True

    resumed_credential, resumed_rpc = _prime_data_plane(sandbox)
    sandbox.resume()
    assert sandbox.state == "RUNNING"
    assert getattr(rpc.requests["resume_session"][-1], "async") is False
    assert resumed_credential.stopped is True
    assert resumed_rpc.closed is True
    assert sandbox._data_plane_credentials is None
    assert sandbox._data_plane_rpc is None
    assert sandbox._data_plane_verified is False

    sandbox.resume_async()
    assert sandbox.state == "RESUMING"
    assert getattr(rpc.requests["resume_session"][-1], "async") is True


def test_resume_raises_resume_failed_error_when_resume_does_not_land():
    class FailedResumeRPC(FakeRPC):
        def resume_session(self, req):
            self.requests["resume_session"].append(req)
            raise FakeDetailedRPCError("ABORTED", "resume failed, session is PAUSED: restore timed out")

    sandbox = Client(rpc=FailedResumeRPC()).create(workspace_id="ws-1", wait=False)

    with pytest.raises(ResumeFailedError, match="restore timed out"):
        sandbox.resume()


def test_resume_raises_resume_wait_timeout_error_at_deadline():
    class SlowResumeRPC(FakeRPC):
        def resume_session(self, req):
            self.requests["resume_session"].append(req)
            raise FakeDetailedRPCError("DEADLINE_EXCEEDED", "Deadline Exceeded")

    sandbox = Client(rpc=SlowResumeRPC()).create(workspace_id="ws-1", wait=False)

    with pytest.raises(ResumeWaitTimeoutError, match="may still be resuming") as exc_info:
        sandbox.resume()
    assert isinstance(exc_info.value, TimeoutError)
    with pytest.raises(CommandTimeoutError):
        sandbox.resume_async()


def test_wait_ready_uses_stream_until_running():
    rpc = FakeRPC()
    rpc.wait_states = [pb.SESSION_STATE_CREATING, pb.SESSION_STATE_RUNNING]
    client = Client(rpc=rpc)

    sandbox = client.create(workspace_id="ws-1", wait=True, timeout=2)

    assert sandbox.state == "RUNNING"
    assert rpc.requests["create_session"][-1].wait_ready is False
    assert len(rpc.requests["wait_session"]) == 1
    assert len(rpc.requests["get_session"]) == 0


def test_runtime_wait_keeps_server_held_create():
    rpc = FakeRPC()

    Client(rpc=rpc).create(workspace_id="ws-1", wait=True, wait_for_runtime=True, timeout=2)

    req = rpc.requests["create_session"][-1]
    assert req.wait_ready is True
    assert req.wait_for_runtime is True


def test_wait_ready_primes_data_plane_from_stream():
    rpc = FakeRPC()
    rpc.wait_data_plane_endpoint = "http://data-plane.test"
    rpc.wait_data_plane_credential = pb.SessionCredential(credential="wait-session-credential")
    rpc.wait_route_status = pb.DATA_PLANE_ROUTE_STATUS_VERIFIED
    sandbox = Client(rpc=rpc).create(workspace_id="ws-1", wait=True, timeout=2)

    assert sandbox._data_plane_rpc is not None
    assert sandbox._data_plane_credentials.current() == "wait-session-credential"
    assert sandbox._data_plane_verified is True


def test_wait_ready_falls_back_to_poll_when_stream_unimplemented():
    rpc = FakeRPC()
    rpc.wait_unimplemented = True
    rpc.get_states = [pb.SESSION_STATE_RUNNING]
    sandbox = Client(rpc=rpc).create(workspace_id="ws-1", wait=False)

    sandbox.wait_ready(timeout=1)

    assert sandbox.state == "RUNNING"
    assert len(rpc.requests["wait_session"]) == 1
    assert len(rpc.requests["get_session"]) == 1


@pytest.mark.parametrize(
    "code,message,recover",
    [
        ("UNIMPLEMENTED", "not implemented", True),
        ("UNAVAILABLE", "service unavailable", True),
        ("DEADLINE_EXCEEDED", "upstream deadline", True),
        ("INTERNAL", "REFUSED_STREAM", True),
        ("INTERNAL", "GOAWAY", True),
        ("INTERNAL", "stream reset", True),
        ("INTERNAL", "stream error", True),
        ("INTERNAL", "NGHTTP2_INTERNAL_ERROR", True),
        ("INTERNAL", "ECONNRESET", True),
        ("INTERNAL", "connection reset by peer", True),
        ("INTERNAL", "socket hang up", True),
        ("INTERNAL", "unexpected EOF", True),
        ("INTERNAL", "stream closed before headers", True),
        ("INTERNAL", "server closed", True),
        ("INTERNAL", "transport closing", True),
        ("INTERNAL", "upstream request timeout", True),
        ("ABORTED", "REFUSED_STREAM", True),
        ("ABORTED", "GOAWAY", True),
        ("ABORTED", "stream reset", True),
        ("ABORTED", "stream error", True),
        ("ABORTED", "NGHTTP2_INTERNAL_ERROR", True),
        ("ABORTED", "ECONNRESET", True),
        ("ABORTED", "connection reset by peer", True),
        ("ABORTED", "socket hang up", True),
        ("ABORTED", "unexpected EOF", True),
        ("ABORTED", "stream closed before headers", True),
        ("ABORTED", "server closed", True),
        ("ABORTED", "transport closing", True),
        ("ABORTED", "upstream request timeout", True),
        ("UNKNOWN", "REFUSED_STREAM", True),
        ("UNKNOWN", "GOAWAY", True),
        ("UNKNOWN", "stream reset", True),
        ("UNKNOWN", "stream error", True),
        ("UNKNOWN", "NGHTTP2_INTERNAL_ERROR", True),
        ("UNKNOWN", "ECONNRESET", True),
        ("UNKNOWN", "connection reset by peer", True),
        ("UNKNOWN", "socket hang up", True),
        ("UNKNOWN", "unexpected EOF", True),
        ("UNKNOWN", "stream closed before headers", True),
        ("UNKNOWN", "server closed", True),
        ("UNKNOWN", "transport closing", True),
        ("UNKNOWN", "upstream request timeout", True),
        ("PERMISSION_DENIED", "NGHTTP2_INTERNAL_ERROR", False),
        ("UNAUTHENTICATED", "NGHTTP2_INTERNAL_ERROR", False),
        ("CANCELLED", "NGHTTP2_INTERNAL_ERROR", True),
        ("INTERNAL", "Received RST_STREAM with error code 2", True),
        ("UNKNOWN", "Stream removed", True),
        ("UNKNOWN", "Socket closed", True),
        ("INTERNAL", "protocol error: missing status", True),
        ("UNKNOWN", "protocol error: no Grpc-Status trailer: unexpected EOF", True),
        ("INTERNAL", "http2: client connection lost", True),
        ("INTERNAL", "http2: timeout awaiting response headers", True),
        ("CANCELLED", "http/2 stream closed with error code CANCEL (0x8)", True),
        (
            "INVALID_ARGUMENT",
            "protocol error: incomplete envelope: http2: server sent GOAWAY and closed the connection",
            True,
        ),
        ("INVALID_ARGUMENT", "invalid session id", False),
        ("CANCELLED", "application failure", False),
        (
            "RESOURCE_EXHAUSTED",
            "http/2 connection closed with error code ENHANCE_YOUR_CALM (0xb), too_many_pings, doubled the interval",
            True,
        ),
        ("RESOURCE_EXHAUSTED", "REFUSED_STREAM", True),
        ("PERMISSION_DENIED", "GOAWAY", True),
        ("RESOURCE_EXHAUSTED", "rate limit exceeded", False),
        ("INTERNAL", "http2: client conn is closed", True),
        ("INVALID_ARGUMENT", "NGHTTP2_INTERNAL_ERROR", False),
        ("RESOURCE_EXHAUSTED", "NGHTTP2_INTERNAL_ERROR", False),
        ("NOT_FOUND", "NGHTTP2_INTERNAL_ERROR", False),
        ("INTERNAL", "application failure", False),
        ("ABORTED", "application failure", False),
        ("UNKNOWN", "application failure", False),
    ],
)
async def test_wait_ready_transport_recovery(sdk, code, message, recover):
    rpc = sdk.control()

    def broken_wait(req, **kwargs):
        async def stream():
            raise AsyncRPCError(code, message)
            yield

        if sdk.asynchronous:
            return stream()
        raise _rpc_error(code, message)

    rpc.wait_session = broken_wait
    rpc.get_states = [pb.SESSION_STATE_RUNNING]
    sandbox = await sdk.call(sdk.client(rpc=rpc).create, workspace_id="ws-1", wait=False)
    if recover:
        await sdk.call(sandbox.wait_ready, timeout=1)
        assert sandbox.state == "RUNNING"
        assert len(rpc.requests["get_session"]) == 1
    else:
        with pytest.raises(Exception):
            await sdk.call(sandbox.wait_ready, timeout=1)
        assert not rpc.requests.get("get_session")


def test_wait_paused_reaches_paused():
    rpc = FakeRPC()
    rpc.get_states = [pb.SESSION_STATE_PAUSING, pb.SESSION_STATE_PAUSED]
    sandbox = Client(rpc=rpc).create(workspace_id="ws-1", wait=False)

    sandbox.wait_paused(timeout=5)

    assert sandbox.state == "PAUSED"


def _pause_poll_clock(monkeypatch, sdk):
    clock = FakeClock()

    async def sleep(seconds):
        clock.sleep(seconds)

    monkeypatch.setattr(sdk.module, "time", SimpleNamespace(monotonic=clock.monotonic, sleep=clock.sleep))
    if sdk.asynchronous:
        monkeypatch.setattr(sdk.module.asyncio, "sleep", sleep)
    return clock


@pytest.mark.parametrize("cancellable", [False, True])
async def test_wait_paused_notices_the_pause_within_one_short_poll(sdk, monkeypatch, cancellable):
    rpc = sdk.control()
    sandbox = await sdk.call(sdk.client(rpc=rpc).create, workspace_id="ws-1", wait=False)
    clock = _pause_poll_clock(monkeypatch, sdk)
    errors = ["NOT_FOUND", "UNAVAILABLE"]
    paused_at = 1.35

    def poll(req):
        if errors:
            raise (AsyncRPCError if sdk.asynchronous else FakeRPCError)(errors.pop(0))
        state = pb.SESSION_STATE_PAUSED if clock.now >= paused_at else pb.SESSION_STATE_PAUSING
        return pb.GetSessionResponse(session=session(state))

    rpc.get_session = sdk.mock(side_effect=poll)
    event = SimpleNamespace(is_set=lambda: False, wait=clock.sleep) if cancellable else None

    await sdk.call(sandbox.wait_paused, timeout=60, cancel_event=event)

    assert sandbox.state == "PAUSED"
    assert set(clock.sleeps) == {0.1}
    assert clock.now - paused_at <= 0.1 + 1e-9


@pytest.mark.parametrize("cancellable", [False, True])
async def test_wait_paused_sees_a_pause_that_lands_just_before_the_deadline(sdk, monkeypatch, cancellable):
    rpc = sdk.control()
    sandbox = await sdk.call(sdk.client(rpc=rpc).create, workspace_id="ws-1", wait=False)
    clock = _pause_poll_clock(monkeypatch, sdk)
    paused_at = 15.4

    def poll(req):
        state = pb.SESSION_STATE_PAUSED if clock.now >= paused_at else pb.SESSION_STATE_PAUSING
        return pb.GetSessionResponse(session=session(state))

    rpc.get_session = sdk.mock(side_effect=poll)
    event = SimpleNamespace(is_set=lambda: False, wait=clock.sleep) if cancellable else None

    await sdk.call(sandbox.wait_paused, timeout=15.75, cancel_event=event)

    assert sandbox.state == "PAUSED"
    assert clock.now <= 15.75 + 1e-9


async def test_wait_paused_reports_a_cancel_set_during_the_last_sleep(sdk, monkeypatch):
    rpc = sdk.control()
    sandbox = await sdk.call(sdk.client(rpc=rpc).create, workspace_id="ws-1", wait=False)
    clock = _pause_poll_clock(monkeypatch, sdk)
    rpc.get_session = sdk.mock(
        return_value=pb.GetSessionResponse(session=session(pb.SESSION_STATE_PAUSING))
    )
    # Reports set only once the clock has reached the deadline, as a cancel raised during the final sleep would.
    event = SimpleNamespace(is_set=lambda: clock.now >= 15.75 - 1e-9, wait=lambda seconds: clock.sleep(seconds))

    with pytest.raises(PauseWaitCancelledError):
        await sdk.call(sandbox.wait_paused, timeout=15.75, cancel_event=event)


async def test_wait_paused_bounds_polls_over_a_long_pause(sdk, monkeypatch):
    rpc = sdk.control()
    sandbox = await sdk.call(sdk.client(rpc=rpc).create, workspace_id="ws-1", wait=False)
    _pause_poll_clock(monkeypatch, sdk)
    rpc.get_session = sdk.mock(
        return_value=pb.GetSessionResponse(session=session(pb.SESSION_STATE_PAUSING))
    )

    with pytest.raises(TimeoutError, match="to pause"):
        await sdk.call(sandbox.wait_paused)

    # 30 polls in the first 3s, 48 more up to 15s, then one per second through the deadline; float drift may add
    # one per step.
    assert 244 <= rpc.get_session.call_count <= 247


def test_wait_paused_retries_not_found(monkeypatch):
    rpc = FakeRPC()
    rpc.get_states = [pb.SESSION_STATE_PAUSED]
    get_session = rpc.get_session
    calls = 0

    def get_session_after_replica_lag(req):
        nonlocal calls
        calls += 1
        if calls == 1:
            raise FakeRPCError("NOT_FOUND")
        return get_session(req)

    rpc.get_session = get_session_after_replica_lag
    sandbox = Client(rpc=rpc).create(workspace_id="ws-1", wait=False)
    monkeypatch.setattr("tenki_sandbox.sandbox.time.sleep", lambda _duration: None)

    sandbox.wait_paused(timeout=5)

    assert sandbox.state == "PAUSED"
    assert calls == 2


@pytest.mark.parametrize("timeout", [0, -1])
def test_wait_paused_nonpositive_timeout_waits_until_paused(monkeypatch, timeout):
    rpc = FakeRPC()
    rpc.get_states = [pb.SESSION_STATE_PAUSING, pb.SESSION_STATE_PAUSED]
    sandbox = Client(rpc=rpc).create(workspace_id="ws-1", wait=False)
    monkeypatch.setattr("tenki_sandbox.sandbox.time.sleep", lambda _duration: None)

    sandbox.wait_paused(timeout=timeout)

    assert sandbox.state == "PAUSED"


def test_wait_paused_unbounded_can_be_cancelled():
    rpc = FakeRPC()
    sandbox = Client(rpc=rpc).create(workspace_id="ws-1", wait=False)
    cancel = threading.Event()
    cancel.set()

    with pytest.raises(PauseWaitCancelledError, match="cancelled locally"):
        sandbox.wait_paused(timeout=0, cancel_event=cancel)

    assert rpc.requests["get_session"] == []


def test_wait_paused_raises_when_pause_rolls_back():
    rpc = FakeRPC()
    rpc.get_states = [pb.SESSION_STATE_PAUSING, pb.SESSION_STATE_RUNNING]
    sandbox = Client(rpc=rpc).create(workspace_id="ws-1", wait=False)

    with pytest.raises(PauseFailedError):
        sandbox.wait_paused(timeout=5)


def test_pause_skips_polling_when_host_pauses_synchronously():
    rpc = FakeRPC()
    sandbox = Client(rpc=rpc).create(workspace_id="ws-1", wait=False)

    def pause_session(req):
        rpc.requests["pause_session"].append(req)
        return pb.PauseSessionResponse(session=_session(pb.SESSION_STATE_PAUSED))

    rpc.pause_session = pause_session
    sandbox.pause()

    assert sandbox.state == "PAUSED"
    assert getattr(rpc.requests["pause_session"][-1], "async") is True
    assert rpc.requests["get_session"] == []


def test_pause_polls_until_paused(monkeypatch):
    rpc = FakeRPC()
    rpc.get_states = [pb.SESSION_STATE_PAUSING, pb.SESSION_STATE_PAUSED]
    sandbox = Client(rpc=rpc).create(workspace_id="ws-1", wait=False)
    monkeypatch.setattr("tenki_sandbox.sandbox.time.sleep", lambda _duration: None)

    sandbox.pause()

    assert sandbox.state == "PAUSED"
    assert len(rpc.requests["pause_session"]) == 1
    assert len(rpc.requests["get_session"]) == 2


def test_pause_surfaces_rollback_as_pause_failed(monkeypatch):
    rpc = FakeRPC()
    rpc.get_states = [pb.SESSION_STATE_PAUSING, pb.SESSION_STATE_RUNNING]
    sandbox = Client(rpc=rpc).create(workspace_id="ws-1", wait=False)
    monkeypatch.setattr("tenki_sandbox.sandbox.time.sleep", lambda _duration: None)

    with pytest.raises(PauseFailedError):
        sandbox.pause()


def _flaky_get_session(rpc, first_error):
    get_session = rpc.get_session
    calls = []

    def get_session_through_gateway(req):
        calls.append(req)
        if len(calls) == 1:
            raise first_error
        return get_session(req)

    rpc.get_session = get_session_through_gateway
    return calls


def test_pause_keeps_polling_through_an_unavailable_poll(monkeypatch):
    rpc = FakeRPC()
    rpc.get_states = [pb.SESSION_STATE_PAUSED]
    calls = _flaky_get_session(rpc, _rpc_error("UNAVAILABLE", "HTTP status 503 Service Unavailable"))
    sandbox = Client(rpc=rpc).create(workspace_id="ws-1", wait=False)
    monkeypatch.setattr("tenki_sandbox.sandbox.time.sleep", lambda _duration: None)

    sandbox.pause()

    assert sandbox.state == "PAUSED"
    assert len(calls) == 2


def test_wait_paused_fails_fast_on_other_poll_errors(monkeypatch):
    rpc = FakeRPC()
    calls = _flaky_get_session(rpc, _rpc_error("PERMISSION_DENIED", "denied"))
    sandbox = Client(rpc=rpc).create(workspace_id="ws-1", wait=False)
    monkeypatch.setattr("tenki_sandbox.sandbox.time.sleep", lambda _duration: None)

    with pytest.raises(PermissionDeniedError, match="denied"):
        sandbox.wait_paused(timeout=5)

    assert len(calls) == 1


def _script_resume(rpc, outcomes):
    def resume_session(req):
        rpc.requests["resume_session"].append(req)
        outcome = outcomes.pop(0)
        if isinstance(outcome, Exception):
            raise outcome
        return pb.ResumeSessionResponse(session=_session(outcome))

    rpc.resume_session = resume_session


def _fake_resume_clock(monkeypatch):
    from types import SimpleNamespace

    import tenki_sandbox.sandbox as module

    now = [0.0]
    sleeps = []

    def sleep(seconds):
        sleeps.append(seconds)
        now[0] += seconds

    monkeypatch.setattr(module, "time", SimpleNamespace(monotonic=lambda: now[0], sleep=sleep))
    return sleeps


def test_resume_retries_unavailable_with_backoff(monkeypatch):
    rpc = FakeRPC()
    sandbox = Client(rpc=rpc).create(workspace_id="ws-1", wait=False)
    torn_down = "paused source is still being torn down, retry shortly"
    _script_resume(
        rpc,
        [
            _rpc_error("UNAVAILABLE", torn_down),
            _rpc_error("UNAVAILABLE", torn_down),
            pb.SESSION_STATE_RUNNING,
        ],
    )
    sleeps = _fake_resume_clock(monkeypatch)
    credential, data_plane = _prime_data_plane(sandbox)

    sandbox.resume()

    assert sandbox.state == "RUNNING"
    assert len(rpc.requests["resume_session"]) == 3
    assert sleeps == [1.0, 2.0]
    assert credential.stopped is True and data_plane.closed is True


def test_resume_raises_last_unavailable_after_budget(monkeypatch):
    rpc = FakeRPC()
    sandbox = Client(rpc=rpc).create(workspace_id="ws-1", wait=False)
    _script_resume(rpc, [_rpc_error("UNAVAILABLE", f"torn down #{n}") for n in range(100)])
    sleeps = _fake_resume_clock(monkeypatch)

    with pytest.raises(UnavailableError) as exc_info:
        sandbox.resume()

    attempts = len(rpc.requests["resume_session"])
    assert str(exc_info.value) == f"torn down #{attempts - 1}"
    assert exc_info.value.retryable is True
    assert sleeps[:5] == [1.0, 2.0, 4.0, 5.0, 5.0]
    assert max(sleeps) == 5.0
    assert sum(sleeps) == 60.0


def test_resume_raises_non_retryable_errors_immediately(monkeypatch):
    rpc = FakeRPC()
    sandbox = Client(rpc=rpc).create(workspace_id="ws-1", wait=False)
    _script_resume(rpc, [_rpc_error("PERMISSION_DENIED", "denied")])
    sleeps = _fake_resume_clock(monkeypatch)

    with pytest.raises(PermissionDeniedError, match="denied"):
        sandbox.resume()

    assert len(rpc.requests["resume_session"]) == 1
    assert sleeps == []


def _session_sequence(rpc, *sessions):
    queue = list(sessions)

    def get_session(req):
        rpc.requests["get_session"].append(req)
        return pb.GetSessionResponse(session=queue.pop(0) if queue else sessions[-1])

    rpc.get_session = get_session


def test_wait_resumed_reaches_running(monkeypatch):
    rpc = FakeRPC()
    rpc.get_states = [pb.SESSION_STATE_RESUMING, pb.SESSION_STATE_RUNNING]
    sandbox = Client(rpc=rpc).create(workspace_id="ws-1", wait=False)
    monkeypatch.setattr("tenki_sandbox.sandbox.time.sleep", lambda _duration: None)

    sandbox.wait_resumed(timeout=5)

    assert sandbox.state == "RUNNING"


def test_wait_resumed_treats_concurrent_pause_as_landed(monkeypatch):
    rpc = FakeRPC()
    rpc.get_states = [
        pb.SESSION_STATE_RESUMING,
        pb.SESSION_STATE_PAUSING,
        pb.SESSION_STATE_PAUSED,
    ]
    sandbox = Client(rpc=rpc).create(workspace_id="ws-1", wait=False)
    monkeypatch.setattr("tenki_sandbox.sandbox.time.sleep", lambda _duration: None)

    sandbox.wait_resumed(timeout=5)

    assert sandbox.state == "PAUSING"


def test_wait_resumed_raises_resume_failed_error_with_last_resume_error(monkeypatch):
    rpc = FakeRPC()
    resuming = _session(pb.SESSION_STATE_RESUMING)
    resuming.paused_at.seconds = 1_700_000_000
    reverted = _session(pb.SESSION_STATE_PAUSED)
    reverted.paused_at.seconds = 1_700_000_000
    reverted.last_resume_error = "restore timed out"
    _session_sequence(rpc, resuming, reverted)
    sandbox = Client(rpc=rpc).create(workspace_id="ws-1", wait=False)
    monkeypatch.setattr("tenki_sandbox.sandbox.time.sleep", lambda _duration: None)

    with pytest.raises(ResumeFailedError, match="reverted to PAUSED: restore timed out"):
        sandbox.wait_resumed(timeout=5)


def test_wait_resumed_ignores_stale_pausing_read_before_resuming(monkeypatch):
    rpc = FakeRPC()
    stale = _session(pb.SESSION_STATE_PAUSING)
    resuming = _session(pb.SESSION_STATE_RESUMING)
    resuming.paused_at.seconds = 1_700_000_000
    reverted = _session(pb.SESSION_STATE_PAUSED)
    reverted.paused_at.seconds = 1_700_000_000
    reverted.last_resume_error = "restore timed out"
    _session_sequence(rpc, stale, resuming, reverted)
    sandbox = Client(rpc=rpc).create(workspace_id="ws-1", wait=False)
    monkeypatch.setattr("tenki_sandbox.sandbox.time.sleep", lambda _duration: None)

    with pytest.raises(ResumeFailedError, match="restore timed out"):
        sandbox.wait_resumed(timeout=5)


def test_wait_resumed_treats_pause_between_polls_as_landed(monkeypatch):
    rpc = FakeRPC()
    resuming = _session(pb.SESSION_STATE_RESUMING)
    resuming.paused_at.seconds = 1_700_000_000
    repaused = _session(pb.SESSION_STATE_PAUSED)
    repaused.paused_at.seconds = 1_700_003_600
    _session_sequence(rpc, resuming, repaused)
    sandbox = Client(rpc=rpc).create(workspace_id="ws-1", wait=False)
    monkeypatch.setattr("tenki_sandbox.sandbox.time.sleep", lambda _duration: None)

    sandbox.wait_resumed(timeout=5)

    assert sandbox.state == "PAUSED"


def test_wait_resumed_reports_revert_after_snapshot_migration_as_failure(monkeypatch):
    rpc = FakeRPC()
    resuming = _session(pb.SESSION_STATE_RESUMING)
    resuming.paused_at.seconds = 1_700_000_000
    resuming.pause_snapshot_id = "restored-snapshot"
    migrated = _session(pb.SESSION_STATE_PAUSED)
    migrated.paused_at.seconds = 1_700_000_000
    migrated.pause_snapshot_id = "migrated-snapshot"
    _session_sequence(rpc, resuming, migrated)
    sandbox = Client(rpc=rpc).create(workspace_id="ws-1", wait=False)
    monkeypatch.setattr("tenki_sandbox.sandbox.time.sleep", lambda _duration: None)

    with pytest.raises(ResumeFailedError):
        sandbox.wait_resumed(timeout=5)


def test_wait_resumed_tolerates_stale_paused_read_before_resuming(monkeypatch):
    rpc = FakeRPC()
    rpc.get_states = [
        pb.SESSION_STATE_PAUSED,
        pb.SESSION_STATE_RESUMING,
        pb.SESSION_STATE_RUNNING,
    ]
    sandbox = Client(rpc=rpc).create(workspace_id="ws-1", wait=False)
    monkeypatch.setattr("tenki_sandbox.sandbox.time.sleep", lambda _duration: None)

    sandbox.wait_resumed(timeout=5)

    assert sandbox.state == "RUNNING"


def test_wait_resumed_raises_on_terminal_state(monkeypatch):
    rpc = FakeRPC()
    rpc.get_states = [pb.SESSION_STATE_TERMINATED]
    sandbox = Client(rpc=rpc).create(workspace_id="ws-1", wait=False)
    monkeypatch.setattr("tenki_sandbox.sandbox.time.sleep", lambda _duration: None)

    with pytest.raises(RuntimeError, match="terminal state"):
        sandbox.wait_resumed(timeout=5)


@pytest.mark.parametrize("timeout", [0, -1])
def test_wait_resumed_nonpositive_timeout_fails_fast(timeout):
    rpc = FakeRPC()
    sandbox = Client(rpc=rpc).create(workspace_id="ws-1", wait=False)

    with pytest.raises(ResumeWaitTimeoutError, match="to resume"):
        sandbox.wait_resumed(timeout=timeout)

    assert rpc.requests["get_session"] == []


def test_wait_resumed_can_be_cancelled():
    rpc = FakeRPC()
    sandbox = Client(rpc=rpc).create(workspace_id="ws-1", wait=False)
    cancel = threading.Event()
    cancel.set()

    with pytest.raises(ResumeWaitCancelledError, match="cancelled locally"):
        sandbox.wait_resumed(timeout=5, cancel_event=cancel)

    assert rpc.requests["get_session"] == []


def test_wait_ready_stream_preserves_terminal_state_error_type():
    rpc = FakeRPC()
    rpc.wait_states = [pb.SESSION_STATE_TERMINATING]
    sandbox = Client(rpc=rpc).create(workspace_id="ws-1", wait=False)

    with pytest.raises(RuntimeError, match="terminal state"):
        sandbox.wait_ready(timeout=1)


@pytest.mark.parametrize("path", ["stream", "poll", "paused"])
def test_terminal_state_waits_raise_session_terminated_error(path):
    rpc = FakeRPC()
    rpc.wait_states = [pb.SESSION_STATE_TERMINATING]
    rpc.wait_unimplemented = path == "poll"
    rpc.get_states = [pb.SESSION_STATE_TERMINATED]
    sandbox = Client(rpc=rpc).create(workspace_id="ws-1", wait=False)

    with pytest.raises(SessionTerminatedError) as exc_info:
        if path == "paused":
            sandbox.wait_paused(timeout=1)
        else:
            sandbox.wait_ready(timeout=1)

    state = "TERMINATING" if path == "stream" else "TERMINATED"
    assert str(exc_info.value) == f"sandbox entered terminal state: {state}"
    assert isinstance(exc_info.value, RuntimeError)
    assert exc_info.value.retryable is True


@pytest.mark.parametrize("elapsed", [0.75, 1.25])
async def test_wait_ready_preserves_remaining_budget(sdk, monkeypatch, elapsed):
    from types import SimpleNamespace

    module = sdk.module

    rpc = sdk.control()
    sandbox = await sdk.call(sdk.client(rpc=rpc).create, workspace_id="ws-1", wait=False)
    clock = iter([0, elapsed, elapsed])
    monkeypatch.setattr(module, "time", SimpleNamespace(monotonic=lambda: next(clock)))
    stream = sdk.mock(side_effect=FakeRPCError("UNAVAILABLE"))
    poll = sdk.mock()
    monkeypatch.setattr(sandbox, "_wait_ready_stream", stream)
    monkeypatch.setattr(sandbox, "_wait_ready_poll", poll)
    if elapsed < 1:
        await sdk.call(sandbox.wait_ready, timeout=1)
        poll.assert_called_once_with(0.25)
    else:
        with pytest.raises(Exception):
            await sdk.call(sandbox.wait_ready, timeout=1)
        poll.assert_not_called()


@pytest.mark.parametrize(
    "code",
    [
        "NOT_FOUND",
        "UNAVAILABLE",
        "DEADLINE_EXCEEDED",
        "PERMISSION_DENIED",
        "UNAUTHENTICATED",
        "CANCELLED",
        "RESOURCE_EXHAUSTED",
    ],
)
async def test_wait_ready_poll_tolerates_transient_errors(sdk, code):
    rpc = sdk.control()
    rpc.wait_unimplemented = True
    original_get = rpc.get_session
    calls = 0

    def get_session(req):
        nonlocal calls
        calls += 1
        if calls == 1:
            raise FakeRPCError(code)
        return original_get(req)

    rpc.get_session = get_session
    sandbox = await sdk.call(sdk.client(rpc=rpc).create, workspace_id="ws-1", wait=False)
    if code in {"NOT_FOUND", "UNAVAILABLE", "DEADLINE_EXCEEDED"}:
        await sdk.call(sandbox.wait_ready, timeout=2)
        assert sandbox.state == "RUNNING"
        assert calls == 2
    else:
        with pytest.raises(Exception):
            await sdk.call(sandbox.wait_ready, timeout=2)
        assert calls == 1


@pytest.mark.parametrize("states", [[], [pb.SESSION_STATE_CREATING]])
async def test_wait_ready_recovers_clean_stream_close(sdk, states):
    rpc = sdk.control()
    rpc.wait_states = states
    sandbox = await sdk.call(sdk.client(rpc=rpc).create, workspace_id="ws-1", wait=False)
    await sdk.call(sandbox.wait_ready, timeout=1)
    assert sandbox.state == "RUNNING"
    assert len(rpc.requests["get_session"]) == 1


@pytest.mark.parametrize("code", ["INTERNAL", "ABORTED", "UNKNOWN", "PERMISSION_DENIED", "CANCELLED"])
@pytest.mark.parametrize(
    "cause",
    [
        FakeRPCError("DEADLINE_EXCEEDED"),
        TimeoutError("upstream deadline"),
        RuntimeError("GOAWAY"),
        RuntimeError("application timeout"),
    ],
)
async def test_wait_ready_classifies_wrapped_transport_errors(sdk, code, cause):
    rpc = sdk.control()

    def fail(req, **kwargs):
        raise FakeRPCError(code) from cause

    rpc.wait_session = fail
    sandbox = await sdk.call(sdk.client(rpc=rpc).create, workspace_id="ws-1", wait=False)
    # GOAWAY is a connection failure under any code; the rest needs a transport-ambiguous code.
    recover = str(cause) == "GOAWAY" or (
        code in {"INTERNAL", "ABORTED", "UNKNOWN", "CANCELLED"} and str(cause) != "application timeout"
    )
    if recover:
        await sdk.call(sandbox.wait_ready, timeout=1)
        assert sandbox.state == "RUNNING"
        assert len(rpc.requests["get_session"]) == 1
    else:
        with pytest.raises(Exception):
            await sdk.call(sandbox.wait_ready, timeout=1)
        assert not rpc.requests.get("get_session")


@pytest.mark.parametrize("states", [[], [pb.SESSION_STATE_CREATING]])
async def test_wait_ready_clean_close_after_budget_raises_timeout(sdk, monkeypatch, states):
    from types import SimpleNamespace

    module = sdk.module

    rpc = sdk.control()
    rpc.wait_states = states
    sandbox = await sdk.call(sdk.client(rpc=rpc).create, workspace_id="ws-1", wait=False)
    clock = iter([0, 1.25])
    monkeypatch.setattr(module, "time", SimpleNamespace(monotonic=lambda: next(clock)))
    with pytest.raises(TimeoutError):
        await sdk.call(sandbox.wait_ready, timeout=1)
    assert not rpc.requests.get("get_session")


def _chained(outer, cause):
    outer.__cause__ = cause
    return outer


def _rpc_error(code, message):
    error = FakeRPCError(code)
    error.args = (message,)
    return error


@pytest.mark.parametrize(
    "make_error,recover",
    [
        (lambda: _chained(SandboxError("injected unavailable"), FakeRPCError("UNAVAILABLE")), True),
        (lambda: _chained(SnapshotNotFoundError("snapshot not found"), FakeRPCError("NOT_FOUND")), True),
        (lambda: _rpc_error("INTERNAL", "Received RST_STREAM with error code 2"), True),
        (lambda: _chained(PermissionDeniedError("denied"), FakeRPCError("PERMISSION_DENIED")), False),
    ],
)
async def test_wait_ready_poll_classifies_mapped_errors(sdk, make_error, recover):
    rpc = sdk.control()
    rpc.wait_unimplemented = True
    original_get = rpc.get_session
    calls = 0

    def get_session(req):
        nonlocal calls
        calls += 1
        if calls == 1:
            raise make_error()
        return original_get(req)

    rpc.get_session = get_session
    sandbox = await sdk.call(sdk.client(rpc=rpc).create, workspace_id="ws-1", wait=False)
    if recover:
        await sdk.call(sandbox.wait_ready, timeout=2)
        assert sandbox.state == "RUNNING"
        assert calls == 2
    else:
        with pytest.raises(PermissionDeniedError):
            await sdk.call(sandbox.wait_ready, timeout=2)
        assert calls == 1


async def test_wait_ready_poll_bounds_rpc_by_remaining_budget(sdk):
    rpc = sdk.control()
    rpc.wait_unimplemented = True
    rpc._accepts_call_timeout = True
    original_get = rpc.get_session
    timeouts = []

    def get_session(req, **kwargs):
        timeouts.append(kwargs.get("timeout"))
        return original_get(req)

    rpc.get_session = get_session
    sandbox = await sdk.call(sdk.client(rpc=rpc).create, workspace_id="ws-1", wait=False)
    await sdk.call(sandbox.wait_ready, timeout=1)
    assert timeouts and 0 < timeouts[0] <= 1


async def test_wait_ready_timeout_reports_last_poll_error(sdk):
    rpc = sdk.control()
    rpc.wait_unimplemented = True

    def get_session(req):
        raise _rpc_error("UNAVAILABLE", "edge unreachable")

    rpc.get_session = get_session
    sandbox = await sdk.call(sdk.client(rpc=rpc).create, workspace_id="ws-1", wait=False)
    with pytest.raises(TimeoutError, match="edge unreachable"):
        await sdk.call(sandbox.wait_ready, timeout=0.3)


@pytest.mark.parametrize("budget,unary_timeout,cap", [(60, None, 10), (60, 2, 2), (1, None, 1)])
async def test_wait_ready_poll_caps_each_attempt(sdk, budget, unary_timeout, cap):
    rpc = sdk.control()
    rpc.wait_unimplemented = True
    rpc._accepts_call_timeout = True
    rpc._timeout = unary_timeout
    original_get = rpc.get_session
    timeouts = []

    def get_session(req, **kwargs):
        timeouts.append(kwargs.get("timeout"))
        return original_get(req)

    rpc.get_session = get_session
    sandbox = await sdk.call(sdk.client(rpc=rpc).create, workspace_id="ws-1", wait=False)
    await sdk.call(sandbox.wait_ready, timeout=budget)
    assert timeouts and 0 < timeouts[0] <= cap


def test_wait_classifier_retries_io_timeout_but_not_terminal_errors():
    from tenki_sandbox.sandbox import (
        _is_retryable_wait_poll_error,
        _is_retryable_wait_stream_error,
    )

    io_timeout = _rpc_error("UNKNOWN", "read tcp 10.0.0.1:443: i/o timeout")
    assert _is_retryable_wait_stream_error(io_timeout)
    assert _is_retryable_wait_poll_error(io_timeout)
    terminal = RuntimeError("sandbox entered terminal state: TERMINATED: connection reset by peer")
    assert not _is_retryable_wait_stream_error(terminal)
    assert not _is_retryable_wait_poll_error(terminal)


async def test_wait_ready_poll_keeps_injected_rpc_contract(sdk):
    class StrictRPC(sdk.control):
        def get_session(self, req):
            return super().get_session(req)

    rpc = StrictRPC()
    rpc.wait_unimplemented = True
    sandbox = await sdk.call(sdk.client(rpc=rpc).create, workspace_id="ws-1", wait=False)
    await sdk.call(sandbox.wait_ready, timeout=1)
    assert sandbox.state == "RUNNING"


@pytest.mark.parametrize("code", ["UNAVAILABLE", "NOT_FOUND"])
def test_wait_resumed_tolerates_transient_poll_failure(monkeypatch, code):
    rpc = FakeRPC()
    rpc.get_states = [pb.SESSION_STATE_RESUMING, pb.SESSION_STATE_RUNNING]
    sandbox = Client(rpc=rpc).create(workspace_id="ws-1", wait=False)
    calls = _flaky_get_session(rpc, _rpc_error(code, "transient"))
    monkeypatch.setattr("tenki_sandbox.sandbox.time.sleep", lambda _duration: None)

    sandbox.wait_resumed(timeout=5)

    assert sandbox.state == "RUNNING"
    assert len(calls) == 3


def test_resume_does_not_retry_ssh_unavailable(monkeypatch):
    from tenki_sandbox.errors import SSHUnavailableError

    rpc = FakeRPC()
    sandbox = Client(rpc=rpc).create(workspace_id="ws-1", wait=False)
    _script_resume(rpc, [_rpc_error("UNAVAILABLE", "ssh gateway unavailable")])
    sleeps = _fake_resume_clock(monkeypatch)
    with pytest.raises(SSHUnavailableError):
        sandbox.resume()
    assert len(rpc.requests["resume_session"]) == 1
    assert sleeps == []


@pytest.mark.parametrize("value", [0, -5, timedelta(0)])
def test_non_positive_pause_retention_falls_back_to_the_workspace_limit(value):
    req = build_create_session_request(workspace_id="ws-1", pause_retention=value)
    assert not req.HasField("pause_retention")


def test_pause_retention_is_sent():
    req = build_create_session_request(workspace_id="ws-1", pause_retention=timedelta(hours=2))
    assert req.pause_retention.seconds == 7200


async def test_async_data_plane_endpoint_hint_waiters_retry_resolver_failure():
    hints = _AsyncDataPlaneEndpointHints()
    calls = 0

    async def resolve():
        nonlocal calls
        calls += 1
        await asyncio.sleep(0.01)
        if calls == 1:
            raise RuntimeError("transient resolver failure")
        return "https://node.test"

    results = await asyncio.gather(*(hints.resolve(resolve) for _ in range(8)), return_exceptions=True)

    assert calls == 2
    assert sum(isinstance(result, RuntimeError) for result in results) == 1
    assert results.count("https://node.test") == 7


async def test_async_volume_detach_waits_past_historical_detached_attachment():
    sandbox = await AsyncClient(rpc=FakeControlRPC()).create(wait=False)
    sandbox._info = dataclasses.replace(
        sandbox.info,
        volume_mounts=(
            VolumeMount(volume_id="vol-1", mount_path="/data", state="DETACHED"),
            VolumeMount(volume_id="vol-1", mount_path="/data", state="SYNC_PENDING"),
        ),
    )

    assert sandbox._is_volume_detached("vol-1") is False
    sandbox._info = dataclasses.replace(
        sandbox.info,
        volume_mounts=tuple(
            dataclasses.replace(mount, state="DETACHED") for mount in sandbox.info.volume_mounts
        ),
    )
    assert sandbox._is_volume_detached("vol-1") is True


async def test_async_create_without_wait_maps_options():
    rpc = FakeControlRPC()
    client = AsyncClient(rpc=rpc)
    sandbox = await client.create(
        workspace_id="ws-1",
        wait=False,
        name="job",
        cpu_cores=4,
        memory_mb=8192,
        env={"A": "B"},
        tags=["Nightly", " gpu "],
        image="pub/polyglot:prod",
    )
    assert isinstance(sandbox, AsyncSandbox)
    req = rpc.requests["create_session"][-1]
    assert req.name == "job"
    assert req.cpu_cores == 4
    assert req.registry_ref == "pub/polyglot:prod"
    assert req.wait_ready is False
    assert list(req.tags) == ["nightly", "gpu"]


async def test_async_create_waits_via_stream():
    rpc = FakeControlRPC()
    rpc.wait_states = [pb.SESSION_STATE_CREATING, pb.SESSION_STATE_RUNNING]
    client = AsyncClient(rpc=rpc)
    sandbox = await client.create(workspace_id="ws-1", wait=True, timeout=5)
    assert sandbox.state == "RUNNING"
    assert rpc.requests["create_session"][-1].wait_ready is False
    assert rpc.requests["wait_session"]


async def test_async_runtime_wait_keeps_server_held_create():
    rpc = FakeControlRPC()

    await AsyncClient(rpc=rpc).create(workspace_id="ws-1", wait=True, wait_for_runtime=True, timeout=5)

    req = rpc.requests["create_session"][-1]
    assert req.wait_ready is True
    assert req.wait_for_runtime is True


async def test_async_create_wait_failure_preserves_closable_sandbox():
    rpc = FakeControlRPC()
    rpc.wait_states = [pb.SESSION_STATE_CREATING]

    with pytest.raises(WaitReadyFailedError) as exc_info:
        await AsyncClient(rpc=rpc).create(workspace_id="ws-1", wait=True, timeout=0)

    assert exc_info.value.sandbox.id == "session-1"
    await exc_info.value.sandbox.close()
    assert rpc.requests["terminate_session"][-1].session_id == "session-1"


async def test_async_create_terminal_wait_failure_is_not_wrapped():
    rpc = FakeControlRPC()
    rpc.wait_states = [pb.SESSION_STATE_TERMINATED]

    with pytest.raises(RuntimeError, match="terminal state") as exc_info:
        await AsyncClient(rpc=rpc).create(workspace_id="ws-1", wait=True, timeout=0)

    assert not isinstance(exc_info.value, WaitReadyFailedError)
    assert isinstance(exc_info.value, SessionTerminatedError)


@pytest.mark.parametrize("path", ["stream", "poll", "paused"])
async def test_async_terminal_state_waits_raise_session_terminated_error(path):
    rpc = FakeControlRPC()
    rpc.wait_states = [pb.SESSION_STATE_TERMINATING]
    rpc.wait_unimplemented = path == "poll"
    rpc.get_states = [pb.SESSION_STATE_TERMINATED]
    sandbox = await AsyncClient(rpc=rpc).create(workspace_id="ws-1", wait=False)

    with pytest.raises(SessionTerminatedError) as exc_info:
        if path == "paused":
            await sandbox.wait_paused(timeout=1)
        else:
            await sandbox.wait_ready(timeout=1)

    state = "TERMINATING" if path == "stream" else "TERMINATED"
    assert str(exc_info.value) == f"sandbox entered terminal state: {state}"
    assert isinstance(exc_info.value, RuntimeError)
    assert exc_info.value.retryable is True


async def test_async_create_skips_wait_stream_when_already_running():
    rpc = FakeControlRPC()
    rpc.create_state = pb.SESSION_STATE_RUNNING
    sandbox = await AsyncClient(rpc=rpc).create(workspace_id="ws-1", wait=True, timeout=5)
    assert sandbox.state == "RUNNING"
    assert "wait_session" not in rpc.requests


async def test_async_wait_falls_back_to_poll_on_unimplemented():
    rpc = FakeControlRPC()
    rpc.wait_unimplemented = True
    rpc.get_states = [pb.SESSION_STATE_RUNNING]
    client = AsyncClient(rpc=rpc)
    sandbox = await client.create(workspace_id="ws-1", wait=True, timeout=5)
    assert sandbox.state == "RUNNING"
    assert rpc.requests["get_session"]  # poll path used


async def test_async_wait_paused_reaches_paused():
    rpc = FakeControlRPC()
    rpc.get_states = [pb.SESSION_STATE_PAUSING, pb.SESSION_STATE_PAUSED]
    sandbox = await AsyncClient(rpc=rpc).create(workspace_id="ws-1", wait=False)

    await sandbox.wait_paused(timeout=5)

    assert sandbox.state == "PAUSED"


async def test_async_wait_paused_retries_not_found(monkeypatch):
    rpc = FakeControlRPC()
    rpc.get_states = [pb.SESSION_STATE_PAUSED]
    get_session = rpc.get_session
    calls = 0

    async def get_session_after_replica_lag(req):
        nonlocal calls
        calls += 1
        if calls == 1:
            raise AsyncRPCError("NOT_FOUND")
        return await get_session(req)

    rpc.get_session = get_session_after_replica_lag
    sandbox = await AsyncClient(rpc=rpc).create(workspace_id="ws-1", wait=False)

    async def no_sleep(_duration):
        return None

    monkeypatch.setattr("tenki_sandbox.aio.sandbox.asyncio.sleep", no_sleep)

    await sandbox.wait_paused(timeout=5)

    assert sandbox.state == "PAUSED"
    assert calls == 2


@pytest.mark.parametrize("timeout", [0, -1])
async def test_async_wait_paused_nonpositive_timeout_waits_until_paused(monkeypatch, timeout):
    rpc = FakeControlRPC()
    rpc.get_states = [pb.SESSION_STATE_PAUSING, pb.SESSION_STATE_PAUSED]
    sandbox = await AsyncClient(rpc=rpc).create(workspace_id="ws-1", wait=False)

    async def no_sleep(_duration):
        return None

    monkeypatch.setattr("tenki_sandbox.aio.sandbox.asyncio.sleep", no_sleep)

    await sandbox.wait_paused(timeout=timeout)

    assert sandbox.state == "PAUSED"


async def test_async_wait_paused_unbounded_can_be_cancelled():
    rpc = FakeControlRPC()
    sandbox = await AsyncClient(rpc=rpc).create(workspace_id="ws-1", wait=False)
    cancel = asyncio.Event()
    cancel.set()

    with pytest.raises(PauseWaitCancelledError, match="cancelled locally"):
        await sandbox.wait_paused(timeout=0, cancel_event=cancel)

    assert "get_session" not in rpc.requests


async def test_async_wait_paused_preserves_task_cancellation():
    rpc = FakeControlRPC()
    rpc.get_states = [pb.SESSION_STATE_PAUSING]
    sandbox = await AsyncClient(rpc=rpc).create(workspace_id="ws-1", wait=False)
    task = asyncio.create_task(sandbox.wait_paused(timeout=0))
    await asyncio.sleep(0)

    task.cancel()

    with pytest.raises(asyncio.CancelledError):
        await task


async def test_async_wait_paused_raises_when_pause_rolls_back():
    rpc = FakeControlRPC()
    rpc.get_states = [pb.SESSION_STATE_PAUSING, pb.SESSION_STATE_RUNNING]
    sandbox = await AsyncClient(rpc=rpc).create(workspace_id="ws-1", wait=False)

    with pytest.raises(PauseFailedError):
        await sandbox.wait_paused(timeout=5)


async def _no_sleep(_duration):
    return None


async def test_async_pause_skips_polling_when_host_pauses_synchronously():
    rpc = FakeControlRPC()
    sandbox = await AsyncClient(rpc=rpc).create(workspace_id="ws-1", wait=False)

    async def pause_session(req):
        rpc._record("pause_session", req)
        return pb.PauseSessionResponse(session=fake_session(pb.SESSION_STATE_PAUSED))

    rpc.pause_session = pause_session
    await sandbox.pause()

    assert sandbox.state == "PAUSED"
    assert getattr(rpc.requests["pause_session"][-1], "async") is True
    assert "get_session" not in rpc.requests


async def test_async_pause_polls_until_paused(monkeypatch):
    rpc = FakeControlRPC()
    rpc.get_states = [pb.SESSION_STATE_PAUSING, pb.SESSION_STATE_PAUSED]
    sandbox = await AsyncClient(rpc=rpc).create(workspace_id="ws-1", wait=False)
    monkeypatch.setattr("tenki_sandbox.aio.sandbox.asyncio.sleep", _no_sleep)

    await sandbox.pause()

    assert sandbox.state == "PAUSED"
    assert len(rpc.requests["pause_session"]) == 1
    assert len(rpc.requests["get_session"]) == 2


async def test_async_pause_surfaces_rollback_as_pause_failed(monkeypatch):
    rpc = FakeControlRPC()
    rpc.get_states = [pb.SESSION_STATE_PAUSING, pb.SESSION_STATE_RUNNING]
    sandbox = await AsyncClient(rpc=rpc).create(workspace_id="ws-1", wait=False)
    monkeypatch.setattr("tenki_sandbox.aio.sandbox.asyncio.sleep", _no_sleep)

    with pytest.raises(PauseFailedError):
        await sandbox.pause()


def _flaky_async_get_session(rpc, first_error):
    get_session = rpc.get_session
    calls = []

    async def get_session_through_gateway(req):
        calls.append(req)
        if len(calls) == 1:
            raise first_error
        return await get_session(req)

    rpc.get_session = get_session_through_gateway
    return calls


class _ClosableDataPlane:
    closed = False

    async def close(self):
        self.closed = True


async def test_async_pause_keeps_polling_through_an_unavailable_poll(monkeypatch):
    rpc = FakeControlRPC()
    rpc.get_states = [pb.SESSION_STATE_PAUSED]
    calls = _flaky_async_get_session(rpc, AsyncRPCError("UNAVAILABLE", "HTTP status 503 Service Unavailable"))
    sandbox = await AsyncClient(rpc=rpc).create(workspace_id="ws-1", wait=False)
    monkeypatch.setattr("tenki_sandbox.aio.sandbox.asyncio.sleep", _no_sleep)

    await sandbox.pause()

    assert sandbox.state == "PAUSED"
    assert len(calls) == 2


async def test_async_wait_paused_fails_fast_on_other_poll_errors(monkeypatch):
    rpc = FakeControlRPC()
    calls = _flaky_async_get_session(rpc, AsyncRPCError("PERMISSION_DENIED", "denied"))
    sandbox = await AsyncClient(rpc=rpc).create(workspace_id="ws-1", wait=False)
    monkeypatch.setattr("tenki_sandbox.aio.sandbox.asyncio.sleep", _no_sleep)

    with pytest.raises(PermissionDeniedError, match="denied"):
        await sandbox.wait_paused(timeout=5)

    assert len(calls) == 1


def _script_async_resume(rpc, outcomes):
    async def resume_session(req):
        rpc._record("resume_session", req)
        outcome = outcomes.pop(0)
        if isinstance(outcome, Exception):
            raise outcome
        return pb.ResumeSessionResponse(session=fake_session(outcome))

    rpc.resume_session = resume_session


def _fake_async_resume_clock(monkeypatch):
    from types import SimpleNamespace

    import tenki_sandbox.aio.sandbox as module

    now = [0.0]
    sleeps = []

    async def sleep(seconds):
        sleeps.append(seconds)
        now[0] += seconds

    monkeypatch.setattr(module, "time", SimpleNamespace(monotonic=lambda: now[0]))
    monkeypatch.setattr("tenki_sandbox.aio.sandbox.asyncio.sleep", sleep)
    return sleeps


async def test_async_resume_retries_unavailable_with_backoff(monkeypatch):
    rpc = FakeControlRPC()
    sandbox = await AsyncClient(rpc=rpc).create(workspace_id="ws-1", wait=False)
    torn_down = "paused source is still being torn down, retry shortly"
    _script_async_resume(
        rpc,
        [
            AsyncRPCError("UNAVAILABLE", torn_down),
            AsyncRPCError("UNAVAILABLE", torn_down),
            pb.SESSION_STATE_RUNNING,
        ],
    )
    sleeps = _fake_async_resume_clock(monkeypatch)
    data_plane = _ClosableDataPlane()
    sandbox._data_plane_rpc = data_plane

    await sandbox.resume()

    assert sandbox.state == "RUNNING"
    assert len(rpc.requests["resume_session"]) == 3
    assert sleeps == [1.0, 2.0]
    assert data_plane.closed is True
    assert sandbox._data_plane_rpc is None


async def test_async_resume_raises_last_unavailable_after_budget(monkeypatch):
    rpc = FakeControlRPC()
    sandbox = await AsyncClient(rpc=rpc).create(workspace_id="ws-1", wait=False)
    _script_async_resume(rpc, [AsyncRPCError("UNAVAILABLE", f"torn down #{n}") for n in range(100)])
    sleeps = _fake_async_resume_clock(monkeypatch)

    with pytest.raises(UnavailableError) as exc_info:
        await sandbox.resume()

    attempts = len(rpc.requests["resume_session"])
    assert str(exc_info.value) == f"torn down #{attempts - 1}"
    assert exc_info.value.retryable is True
    assert sleeps[:5] == [1.0, 2.0, 4.0, 5.0, 5.0]
    assert max(sleeps) == 5.0
    assert sum(sleeps) == 60.0


async def test_async_resume_raises_non_retryable_errors_immediately(monkeypatch):
    rpc = FakeControlRPC()
    sandbox = await AsyncClient(rpc=rpc).create(workspace_id="ws-1", wait=False)
    _script_async_resume(rpc, [AsyncRPCError("PERMISSION_DENIED", "denied")])
    sleeps = _fake_async_resume_clock(monkeypatch)

    with pytest.raises(PermissionDeniedError, match="denied"):
        await sandbox.resume()

    assert len(rpc.requests["resume_session"]) == 1
    assert sleeps == []


async def test_async_wait_resumed_reaches_running(monkeypatch):
    rpc = FakeControlRPC()
    rpc.get_states = [pb.SESSION_STATE_RESUMING, pb.SESSION_STATE_RUNNING]
    sandbox = await AsyncClient(rpc=rpc).create(workspace_id="ws-1", wait=False)

    async def no_sleep(_duration):
        return None

    monkeypatch.setattr("tenki_sandbox.aio.sandbox.asyncio.sleep", no_sleep)

    await sandbox.wait_resumed(timeout=5)

    assert sandbox.state == "RUNNING"


async def test_async_wait_resumed_treats_concurrent_pause_as_landed(monkeypatch):
    rpc = FakeControlRPC()
    rpc.get_states = [
        pb.SESSION_STATE_RESUMING,
        pb.SESSION_STATE_PAUSING,
        pb.SESSION_STATE_PAUSED,
    ]
    sandbox = await AsyncClient(rpc=rpc).create(workspace_id="ws-1", wait=False)

    async def no_sleep(_duration):
        return None

    monkeypatch.setattr("tenki_sandbox.aio.sandbox.asyncio.sleep", no_sleep)

    await sandbox.wait_resumed(timeout=5)

    assert sandbox.state == "PAUSING"


async def test_async_wait_resumed_raises_resume_failed_error_with_last_resume_error(monkeypatch):
    rpc = FakeControlRPC()
    resuming = session(pb.SESSION_STATE_RESUMING)
    resuming.paused_at.seconds = 1_700_000_000
    reverted = session(pb.SESSION_STATE_PAUSED)
    reverted.paused_at.seconds = 1_700_000_000
    reverted.last_resume_error = "restore timed out"
    responses = [resuming, reverted]

    async def get_session(req):
        rpc._record("get_session", req)
        return pb.GetSessionResponse(session=responses.pop(0) if responses else reverted)

    rpc.get_session = get_session
    sandbox = await AsyncClient(rpc=rpc).create(workspace_id="ws-1", wait=False)

    async def no_sleep(_duration):
        return None

    monkeypatch.setattr("tenki_sandbox.aio.sandbox.asyncio.sleep", no_sleep)

    with pytest.raises(ResumeFailedError, match="reverted to PAUSED: restore timed out"):
        await sandbox.wait_resumed(timeout=5)


async def test_async_wait_resumed_ignores_stale_pausing_read_before_resuming(monkeypatch):
    rpc = FakeControlRPC()
    stale = session(pb.SESSION_STATE_PAUSING)
    resuming = session(pb.SESSION_STATE_RESUMING)
    resuming.paused_at.seconds = 1_700_000_000
    reverted = session(pb.SESSION_STATE_PAUSED)
    reverted.paused_at.seconds = 1_700_000_000
    reverted.last_resume_error = "restore timed out"
    responses = [stale, resuming, reverted]

    async def get_session(req):
        rpc._record("get_session", req)
        return pb.GetSessionResponse(session=responses.pop(0) if responses else reverted)

    rpc.get_session = get_session
    sandbox = await AsyncClient(rpc=rpc).create(workspace_id="ws-1", wait=False)

    async def no_sleep(_duration):
        return None

    monkeypatch.setattr("tenki_sandbox.aio.sandbox.asyncio.sleep", no_sleep)

    with pytest.raises(ResumeFailedError, match="restore timed out"):
        await sandbox.wait_resumed(timeout=5)


async def test_async_wait_resumed_treats_pause_between_polls_as_landed(monkeypatch):
    rpc = FakeControlRPC()
    resuming = session(pb.SESSION_STATE_RESUMING)
    resuming.paused_at.seconds = 1_700_000_000
    repaused = session(pb.SESSION_STATE_PAUSED)
    repaused.paused_at.seconds = 1_700_003_600
    responses = [resuming, repaused]

    async def get_session(req):
        rpc._record("get_session", req)
        return pb.GetSessionResponse(session=responses.pop(0) if responses else repaused)

    rpc.get_session = get_session
    sandbox = await AsyncClient(rpc=rpc).create(workspace_id="ws-1", wait=False)

    async def no_sleep(_duration):
        return None

    monkeypatch.setattr("tenki_sandbox.aio.sandbox.asyncio.sleep", no_sleep)

    await sandbox.wait_resumed(timeout=5)

    assert sandbox.state == "PAUSED"


async def test_async_wait_resumed_reports_revert_after_snapshot_migration_as_failure(monkeypatch):
    rpc = FakeControlRPC()
    resuming = session(pb.SESSION_STATE_RESUMING)
    resuming.paused_at.seconds = 1_700_000_000
    resuming.pause_snapshot_id = "restored-snapshot"
    migrated = session(pb.SESSION_STATE_PAUSED)
    migrated.paused_at.seconds = 1_700_000_000
    migrated.pause_snapshot_id = "migrated-snapshot"
    responses = [resuming, migrated]

    async def get_session(req):
        rpc._record("get_session", req)
        return pb.GetSessionResponse(session=responses.pop(0) if responses else migrated)

    rpc.get_session = get_session
    sandbox = await AsyncClient(rpc=rpc).create(workspace_id="ws-1", wait=False)

    async def no_sleep(_duration):
        return None

    monkeypatch.setattr("tenki_sandbox.aio.sandbox.asyncio.sleep", no_sleep)

    with pytest.raises(ResumeFailedError):
        await sandbox.wait_resumed(timeout=5)


async def test_async_wait_resumed_can_be_cancelled():
    rpc = FakeControlRPC()
    sandbox = await AsyncClient(rpc=rpc).create(workspace_id="ws-1", wait=False)
    cancel = asyncio.Event()
    cancel.set()

    with pytest.raises(ResumeWaitCancelledError, match="cancelled locally"):
        await sandbox.wait_resumed(timeout=5, cancel_event=cancel)

    assert "get_session" not in rpc.requests


async def test_async_wait_ready_primes_data_plane_from_stream():
    rpc = FakeControlRPC()
    rpc.wait_states = [pb.SESSION_STATE_CREATING, pb.SESSION_STATE_RUNNING]
    rpc.wait_data_plane_endpoint = "http://data-plane.test"
    rpc.wait_data_plane_credential = pb.SessionCredential(credential="wait-session-credential")
    rpc.wait_route_status = pb.DATA_PLANE_ROUTE_STATUS_VERIFIED
    sandbox = await AsyncClient(rpc=rpc).create(workspace_id="ws-1", wait=True, timeout=5)
    assert sandbox._data_plane_rpc is not None
    assert sandbox._data_plane_credentials.current() == "wait-session-credential"
    assert sandbox._data_plane_verified is True


async def test_async_context_manager_terminates():
    rpc = FakeControlRPC()
    client = AsyncClient(rpc=rpc)
    async with await client.create(workspace_id="ws-1", wait=False) as sandbox:
        assert sandbox.state == "CREATING"
    assert rpc.requests["terminate_session"]


async def test_async_close_resets_data_plane_fields():
    from tenki_sandbox.aio.data_plane import AsyncDataPlaneCredentialManager

    rpc = FakeControlRPC()
    sandbox = await AsyncClient(rpc=rpc).create(workspace_id="ws-1", wait=False)

    class _DP:
        def __init__(self):
            self.closed = False

        async def close(self):
            self.closed = True

    dp = _DP()
    sandbox._data_plane_rpc = dp
    sandbox._data_plane_credentials = AsyncDataPlaneCredentialManager(sandbox)
    sandbox._data_plane_verified = True

    await sandbox.close()

    # torn down and nulled (no closed channel left referenced), then terminated
    assert dp.closed is True
    assert sandbox._data_plane_rpc is None
    assert sandbox._data_plane_credentials is None
    assert sandbox._data_plane_verified is False
    assert rpc.requests["terminate_session"]


async def test_async_pause_and_resume_reset_data_plane_fields():
    from tenki_sandbox.aio.data_plane import AsyncDataPlaneCredentialManager

    rpc = FakeControlRPC()
    sandbox = await AsyncClient(rpc=rpc).create(workspace_id="ws-1", wait=False)

    class _DP:
        def __init__(self):
            self.closed = False

        async def close(self):
            self.closed = True

    paused_dp = _DP()
    sandbox._data_plane_rpc = paused_dp
    sandbox._data_plane_credentials = AsyncDataPlaneCredentialManager(sandbox)
    sandbox._data_plane_verified = True

    rpc.get_states = [pb.SESSION_STATE_PAUSED]
    await sandbox.pause()

    assert sandbox.state == "PAUSED"
    assert getattr(rpc.requests["pause_session"][-1], "async") is True
    assert len(rpc.requests["get_session"]) == 1
    assert paused_dp.closed is True
    assert sandbox._data_plane_rpc is None
    assert sandbox._data_plane_credentials is None
    assert sandbox._data_plane_verified is False

    await sandbox.pause_async()
    assert sandbox.state == "PAUSING"
    assert getattr(rpc.requests["pause_session"][-1], "async") is True

    resumed_dp = _DP()
    sandbox._data_plane_rpc = resumed_dp
    sandbox._data_plane_credentials = AsyncDataPlaneCredentialManager(sandbox)
    sandbox._data_plane_verified = True

    await sandbox.resume()

    assert sandbox.state == "RUNNING"
    assert getattr(rpc.requests["resume_session"][-1], "async") is False
    assert resumed_dp.closed is True
    assert sandbox._data_plane_rpc is None
    assert sandbox._data_plane_credentials is None
    assert sandbox._data_plane_verified is False

    await sandbox.resume_async()
    assert sandbox.state == "RESUMING"
    assert getattr(rpc.requests["resume_session"][-1], "async") is True


async def test_async_resume_raises_resume_failed_error_when_resume_does_not_land():
    class FailedResumeRPC(FakeControlRPC):
        async def resume_session(self, req):
            self._record("resume_session", req)
            raise AsyncRPCError("ABORTED", "resume failed, session is PAUSED: restore timed out")

    sandbox = await AsyncClient(rpc=FailedResumeRPC()).create(workspace_id="ws-1", wait=False)

    with pytest.raises(ResumeFailedError, match="restore timed out"):
        await sandbox.resume()


async def test_async_resume_raises_resume_wait_timeout_error_at_deadline():
    class SlowResumeRPC(FakeControlRPC):
        async def resume_session(self, req):
            self._record("resume_session", req)
            raise AsyncRPCError("DEADLINE_EXCEEDED", "Deadline Exceeded")

    sandbox = await AsyncClient(rpc=SlowResumeRPC()).create(workspace_id="ws-1", wait=False)

    with pytest.raises(ResumeWaitTimeoutError, match="may still be resuming") as exc_info:
        await sandbox.resume()
    assert isinstance(exc_info.value, TimeoutError)
    with pytest.raises(CommandTimeoutError):
        await sandbox.resume_async()


async def test_async_client_close_awaits_rpc_close():
    rpc = FakeControlRPC()
    client = AsyncClient(rpc=rpc)
    await client.close()
    assert rpc.closed


@pytest.mark.asyncio
async def test_async_sandbox_create_keeps_owned_client_open_for_wait_failure(monkeypatch):
    # The sandbox exists server-side and rides out on the error, so the caller
    # still needs a live channel to terminate it through.
    rpc = FakeControlRPC()

    def fail_wait(req, **kwargs):
        raise AsyncRPCError("PERMISSION_DENIED")

    rpc.wait_session = fail_wait
    client = AsyncClient(rpc=rpc)
    monkeypatch.setattr("tenki_sandbox.aio.client.AsyncClient", lambda **_kwargs: client)

    with pytest.raises(WaitReadyFailedError) as exc_info:
        await AsyncSandbox.create(wait=True, timeout=0)

    assert not rpc.closed
    async with exc_info.value.sandbox as sandbox:
        assert sandbox._owns_client
    assert rpc.requests["terminate_session"][-1].session_id == "session-1"
    assert rpc.closed


@pytest.mark.parametrize("code", ["UNAVAILABLE", "NOT_FOUND"])
async def test_async_wait_resumed_tolerates_transient_poll_failure(monkeypatch, code):
    rpc = FakeControlRPC()
    rpc.get_states = [pb.SESSION_STATE_RESUMING, pb.SESSION_STATE_RUNNING]
    sandbox = await AsyncClient(rpc=rpc).create(workspace_id="ws-1", wait=False)
    calls = _flaky_async_get_session(rpc, AsyncRPCError(code, "transient"))
    monkeypatch.setattr("tenki_sandbox.aio.sandbox.asyncio.sleep", _no_sleep)

    await sandbox.wait_resumed(timeout=5)

    assert sandbox.state == "RUNNING"
    assert len(calls) == 3


async def test_async_resume_does_not_retry_ssh_unavailable(monkeypatch):
    from tenki_sandbox.errors import SSHUnavailableError

    rpc = FakeControlRPC()
    sandbox = await AsyncClient(rpc=rpc).create(workspace_id="ws-1", wait=False)
    _script_async_resume(rpc, [AsyncRPCError("UNAVAILABLE", "ssh gateway unavailable")])
    sleeps = _fake_async_resume_clock(monkeypatch)
    with pytest.raises(SSHUnavailableError):
        await sandbox.resume()
    assert len(rpc.requests["resume_session"]) == 1
    assert sleeps == []


DETACH_WAIT_CASES = pytest.mark.parametrize(
    ("wait", "detached_on_refresh", "want_refreshes", "want_sleeps", "want_states", "times_out"),
    [
        (3, None, 7, [0.5] * 6, ["SYNC_PENDING"], True),
        (3, 7, 7, [0.5] * 6, ["DETACHED"], False),
        (0.7, None, 3, [0.5, 0.2], ["SYNC_PENDING"], True),
        (0, None, 0, [], [], False),
    ],
    ids=["never detaches", "detaches at the deadline", "last sleep is cut to the time left", "does not wait"],
)

@DETACH_WAIT_CASES
async def test_async_volume_detach_wait(
    monkeypatch, wait, detached_on_refresh, want_refreshes, want_sleeps, want_states, times_out
):
    sandbox = await AsyncClient(rpc=FakeControlRPC()).create(wait=False)
    clock = FakeClock()
    refreshes = []

    def set_state(state):
        mounts = (VolumeMount(volume_id="vol-1", mount_path="/data", state=state),)
        sandbox._info = dataclasses.replace(sandbox.info, volume_mounts=mounts)

    async def refresh():
        refreshes.append(clock.now)
        set_state("DETACHED" if len(refreshes) == detached_on_refresh else "SYNC_PENDING")

    class FakeAsyncio:
        def __getattr__(self, name):
            return getattr(asyncio, name)

        async def sleep(self, seconds):
            clock.sleep(seconds)

    monkeypatch.setattr(aio_sandbox_module, "asyncio", FakeAsyncio())

    set_state("ATTACHED")
    monkeypatch.setattr(sandbox, "refresh", refresh)
    monkeypatch.setattr(aio_sandbox_module, "time", clock)
    if times_out:
        with pytest.raises(VolumeDetachWaitTimeoutError, match="timeout waiting for volume vol-1 to detach") as raised:
            await sandbox.detach_volume("vol-1", wait=wait)
        assert isinstance(raised.value, TimeoutError)
    else:
        await sandbox.detach_volume("vol-1", wait=wait)
    assert [mount.state for mount in sandbox.info.volume_mounts] == want_states
    assert len(refreshes) == want_refreshes
    assert clock.sleeps == pytest.approx(want_sleeps)
