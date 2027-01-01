from __future__ import annotations

import asyncio
import threading
from concurrent.futures import Future, ThreadPoolExecutor
from unittest.mock import AsyncMock, Mock

import pytest
from _fakes import FakeAsyncDataPlaneRPC, FakeProcessRPC, FakeRPCError

from tenki_sandbox._pb import pb
from tenki_sandbox.errors import (
    CapabilityUnavailableError,
    InvalidStateError,
    PermissionDeniedError,
    SandboxError,
    SessionTerminatedError,
    UnavailableError,
)


def paused():
    return FakeRPCError("FAILED_PRECONDITION", "session not RUNNING (state=PAUSED)")


def grant(*, supported=True):
    return pb.CreateSessionCredentialResponse(
        data_plane_endpoint="https://resumed.test",
        route_status=pb.DATA_PLANE_ROUTE_STATUS_VERIFIED,
        credential=pb.SessionCredential(
            credential="fresh", file_user_supported=supported, run_as_user_supported=supported,
        ),
    )


@pytest.fixture
def host(sdk, monkeypatch):
    rpc = FakeAsyncDataPlaneRPC() if sdk.asynchronous else FakeProcessRPC()
    rpc.endpoint = "https://resumed.test"
    rpc.files["file"] = b"contents"
    rpc.close = sdk.mock()
    rpc.remove = sdk.mock()
    rpc.mkdir = sdk.mock()
    name = "AsyncGrpcDataPlaneRPC" if sdk.asynchronous else "GrpcDataPlaneRPC"
    monkeypatch.setattr(sdk.module, name, lambda endpoint, credentials, session_id: rpc)
    return rpc


@pytest.mark.parametrize("operation", ["read_bytes", "write_bytes", "list", "stat", "mkdir", "remove", "exec"])
async def test_operation_resumes_once_before_dispatch(sdk, host, operation):
    rpc = sdk.control()
    rpc.get_states = [pb.SESSION_STATE_PAUSED]
    rpc.create_session_credential = sdk.mock(side_effect=[paused(), grant()])
    sandbox = await sdk.call(sdk.client(rpc=rpc).get, "session-1")
    assert not rpc.requests.get("resume_session")
    if operation == "exec":
        assert (await sdk.call(sandbox.exec, "true", user="root")).ok
        assert len(host.run_starts) == 1
    else:
        args = ("file", b"new") if operation == "write_bytes" else ("file",)
        await sdk.call(getattr(sandbox.fs, operation), *args, user="root" if operation == "stat" else None)
    assert sandbox.state == "RUNNING"
    request, = rpc.requests["resume_session"]
    assert request.session_id == sandbox.id and not getattr(request, "async")
    assert sandbox._data_plane_credentials.current_for(host.endpoint) == ("fresh", True)
    await sdk.call(sandbox.fs.stat, "file")
    assert rpc.create_session_credential.call_count == 2


async def test_local_validation_precedes_resume(sdk):
    rpc = sdk.control()
    rpc.get_states = [pb.SESSION_STATE_PAUSED]
    rpc.create_session_credential = sdk.mock(side_effect=paused())
    sandbox = await sdk.call(sdk.client(rpc=rpc).get, "session-1")

    with pytest.raises(ValueError, match="empty command"):
        await sdk.call(sandbox.exec, [])
    with pytest.raises(TypeError, match="argv"):
        await sdk.call(sandbox.start, "cmd", ["arg"])
    with pytest.raises(ValueError, match="timeout must not be NaN"):
        await sdk.call(sandbox.exec, "cmd", timeout=float("nan"))
    with pytest.raises(SandboxError, match="out of range"):
        await sdk.call(sandbox.fs.mkdir, "dir", mode=-1)
    with pytest.raises(ValueError, match="out of range"):
        await sdk.call(sandbox.fs.write_stream, "file", [b"content"], mode=-1)

    rpc.create_session_credential.assert_not_called()
    assert not rpc.requests.get("resume_session")


async def test_named_command_rechecks_host_on_establishment_retry(sdk, host):
    rpc = sdk.control()
    rpc.create_session_credential = sdk.mock(side_effect=[paused(), grant(), grant(supported=False)])
    sandbox = await sdk.call(sdk.client(rpc=rpc).get, "session-1")

    def moved(requests):
        sandbox._run_as_user_supported = False
        raise FakeRPCError("UNIMPLEMENTED", "404")

    host.run = Mock(side_effect=moved)
    with pytest.raises(CapabilityUnavailableError):
        await sdk.call(sandbox.exec, "true", user="root")
    host.run.assert_called_once()
    assert len(rpc.requests["resume_session"]) == 1


@pytest.mark.parametrize("observed_by", ["refresh", "renewal"])
async def test_observed_pause_retires_warm_transport_without_resuming(sdk, host, observed_by):
    rpc = sdk.control()
    rpc.get_states = [pb.SESSION_STATE_RUNNING, pb.SESSION_STATE_PAUSED]
    rpc.create_session_credential = sdk.mock(return_value=grant())
    sandbox = await sdk.call(sdk.client(rpc=rpc).get, "session-1")
    await sdk.call(sandbox.fs.stat, "file")
    if observed_by == "refresh":
        await sdk.call(sandbox.refresh)
    else:
        rpc.create_session_credential.side_effect = paused()
        with pytest.raises(InvalidStateError):
            await sdk.call(sandbox._renew_data_plane)
    host.close.assert_called_once()
    assert not rpc.requests.get("resume_session")
    rpc.create_session_credential.side_effect = [paused(), grant(supported=False)]
    with pytest.raises(CapabilityUnavailableError):
        await sdk.call(sandbox.fs.remove, "file", user="root")
    host.remove.assert_not_called()
    assert len(rpc.requests["resume_session"]) == 1


@pytest.mark.parametrize("user", [None, "root"])
@pytest.mark.parametrize(
    ("state", "waits"),
    [("PAUSED", False), ("PAUSED_OTHER", True), ("PAUSING", True), ("USER_SHUTDOWN", False)],
)
async def test_opt_out_and_other_states_do_not_resume(sdk, monkeypatch, state, waits, user):
    monkeypatch.setattr(sdk.module, "_DATA_PLANE_READY_TIMEOUT", 0.2)
    rpc = sdk.control()
    rpc.create_session_credential = sdk.mock(
        side_effect=FakeRPCError("FAILED_PRECONDITION", f"session not RUNNING (state={state})")
    )
    client = sdk.client(rpc=rpc, auto_resume=state != "PAUSED")
    sandbox = await sdk.call(client.get, "session-1")
    with pytest.raises(InvalidStateError, match=state):
        await sdk.call(sandbox.fs.remove, "file", user=user)
    assert (rpc.create_session_credential.call_count > 1) is waits
    assert not rpc.requests.get("resume_session")


async def test_no_dial_wake_or_second_resume(sdk):
    rpc = sdk.control()
    rpc.create_session_credential = sdk.mock(side_effect=paused())
    sandbox = await sdk.call(sdk.client(rpc=rpc).get, "session-1")
    with pytest.raises(InvalidStateError):
        await sdk.call(sandbox.dial, "/socket")
    assert not rpc.requests.get("resume_session")
    with pytest.raises(InvalidStateError):
        await sdk.call(sandbox.exec, "true")
    assert len(rpc.requests["resume_session"]) == 1


async def test_never_replay_dispatched_write(sdk, host):
    rpc = sdk.control()
    rpc.create_session_credential = sdk.mock(return_value=grant())
    sandbox = await sdk.call(sdk.client(rpc=rpc).get, "session-1")
    host.write_file = sdk.mock(side_effect=paused())
    with pytest.raises(InvalidStateError):
        await sdk.call(sandbox.fs.write_bytes, "file", b"data")
    host.write_file.assert_called_once()
    assert not rpc.requests.get("resume_session")


async def test_resume_failure_shared_and_next_call_can_retry(sdk, host):
    rpc = sdk.control()
    rpc.create_session_credential = sdk.mock(side_effect=[paused(), paused(), grant()])
    sandbox = await sdk.call(sdk.client(rpc=rpc).get, "session-1")
    resume = rpc.resume_session
    if sdk.asynchronous:
        started, proceed = asyncio.Event(), asyncio.Event()

        async def deny(req):
            started.set()
            await proceed.wait()
            raise PermissionDeniedError("resume denied")

        rpc.resume_session = sdk.mock(side_effect=deny)
        first = asyncio.create_task(sandbox.fs.remove("file"))
        await asyncio.wait_for(started.wait(), timeout=5)
        second = asyncio.create_task(sandbox.exec("true"))
        cancelled = asyncio.create_task(sandbox.fs.stat("file"))
        await asyncio.sleep(0)
        cancelled.cancel()
        with pytest.raises(asyncio.CancelledError):
            await cancelled
        proceed.set()
        failures = await asyncio.gather(first, second, return_exceptions=True)
        assert all(isinstance(err, PermissionDeniedError) for err in failures)
    else:
        started, joined = threading.Event(), threading.Event()

        def deny(req):
            started.set()
            assert joined.wait(5)
            raise PermissionDeniedError("resume denied")

        rpc.resume_session = sdk.mock(side_effect=deny)
        with ThreadPoolExecutor(max_workers=2) as pool:
            first = pool.submit(sandbox.fs.remove, "file")
            assert started.wait(5)
            pending = sandbox._operation_credential
            result = pending.result

            def join():
                joined.set()
                return result()

            pending.result = join
            second = pool.submit(sandbox.exec, "true")
            for future in (first, second):
                with pytest.raises(PermissionDeniedError):
                    future.result(timeout=5)
    rpc.resume_session.assert_called_once()
    host.remove.assert_not_called()
    assert host.run_starts == []
    rpc.resume_session = resume
    await sdk.call(sandbox.fs.remove, "file")
    host.remove.assert_called_once()


@pytest.mark.parametrize("finish", ["release", "close"])
async def test_closed_while_resuming_ignores_retry_and_late_success(sdk, host, finish, monkeypatch):
    rpc = sdk.control()
    rpc.get_states = [pb.SESSION_STATE_PAUSED]
    rpc.create_session_credential = sdk.mock(side_effect=paused())
    sandbox = await sdk.call(sdk.client(rpc=rpc).get, "session-1")
    resume = rpc.resume_session
    monkeypatch.setattr(sdk.module, "_RESUME_RETRY_INITIAL_DELAY", 0)
    if sdk.asynchronous:
        async def interrupt(req):
            await getattr(sandbox, finish)()
            if finish == "release":
                raise FakeRPCError("UNAVAILABLE", "still tearing down")
            return await resume(req)
    else:
        def interrupt(req):
            getattr(sandbox, finish)()
            if finish == "release":
                raise FakeRPCError("UNAVAILABLE", "still tearing down")
            return resume(req)

    rpc.resume_session = sdk.mock(side_effect=interrupt)
    with pytest.raises(RuntimeError, match="closed or released"):
        await sdk.call(sandbox.exec, "true")
    rpc.resume_session.assert_called_once()
    rpc.create_session_credential.assert_called_once()
    assert sandbox.state == ("TERMINATED" if finish == "close" else "PAUSED")
    assert not host.run_starts


@pytest.mark.parametrize("failed", [False, True])
async def test_resume_checks_route_before_dispatch(sdk, host, failed):
    rpc = sdk.control()
    status = pb.DATA_PLANE_ROUTE_STATUS_FAILED if failed else pb.DATA_PLANE_ROUTE_STATUS_NOT_READY
    rpc.create_session_credential = sdk.mock(
        side_effect=[paused(), pb.CreateSessionCredentialResponse(route_status=status), grant()]
    )
    sandbox = await sdk.call(sdk.client(rpc=rpc).get, "session-1")
    if failed:
        with pytest.raises(RuntimeError, match="DATA_PLANE_ROUTE_STATUS_FAILED"):
            await sdk.call(sandbox.exec, "true")
        assert not host.run_starts
    else:
        assert (await sdk.call(sandbox.exec, "true")).ok
        assert len(host.run_starts) == 1
    assert len(rpc.requests["resume_session"]) == 1


async def test_async_cancelled_owner_never_resumes():
    from _fakes import FakeControlRPC
    from tenki_sandbox import AsyncClient

    rpc = FakeControlRPC()
    started = asyncio.Event()

    async def credential(req):
        started.set()
        await asyncio.Future()

    rpc.create_session_credential = credential
    sandbox = await AsyncClient(rpc=rpc).get("session-1")
    task = asyncio.create_task(sandbox.exec("true"))
    await asyncio.wait_for(started.wait(), timeout=5)
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
    assert sandbox._operation_credential is None
    assert not rpc.requests.get("resume_session")


@pytest.mark.parametrize("late_pause", [False, True])
@pytest.mark.parametrize("user", [None, "root"])
async def test_refresh_during_operation_rechecks_credential(sdk, host, late_pause, user):
    rpc = sdk.control()
    sandbox = await sdk.call(sdk.client(rpc=rpc).get, "session-1")
    rpc.get_states = [pb.SESSION_STATE_PAUSED]
    replies = [grant()] if late_pause else [paused(), grant()]

    def reply():
        rpc.create_session_credential = sdk.mock(side_effect=replies)
        if late_pause:
            raise paused()
        return grant(supported=False)

    if sdk.asynchronous:
        async def crossed_pause(req):
            await sandbox.refresh()
            return reply()
    else:
        def crossed_pause(req):
            sandbox.refresh()
            return reply()

    rpc.create_session_credential = crossed_pause
    await sdk.call(sandbox.fs.stat, "file", user=user)
    assert rpc.create_session_credential.call_count == len(replies)
    assert len(rpc.requests.get("resume_session", [])) == int(not late_pause)


@pytest.mark.parametrize("late_pause", [False, True])
async def test_late_renewal_does_not_replace_or_retire_resumed_host(sdk, host, late_pause):
    rpc = sdk.control()
    sandbox = await sdk.call(sdk.client(rpc=rpc).get, "session-1")
    rpc.get_states = [pb.SESSION_STATE_PAUSED]

    def late_reply():
        if late_pause:
            raise paused()
        old = grant(supported=False)
        old.data_plane_endpoint = "https://stale.test"
        return old

    if sdk.asynchronous:
        async def crossed_pause(req):
            await sandbox.wait_paused()
            await sandbox._apply_data_plane_response(host.endpoint, grant().credential, grant().route_status)
            return late_reply()
    else:
        def crossed_pause(req):
            sandbox.wait_paused()
            sandbox._apply_data_plane_response(host.endpoint, grant().credential, grant().route_status)
            return late_reply()

    rpc.create_session_credential = crossed_pause
    assert await sdk.call(sandbox._renew_data_plane) == ""
    assert not rpc.requests.get("resume_session")
    host.close.assert_not_called()
    assert sandbox._data_plane_rpc is host
    assert sandbox._file_user_supported and sandbox._run_as_user_supported


async def test_async_cancelling_owner_preserves_waiting_command(monkeypatch):
    from _fakes import FakeControlRPC
    from tenki_sandbox import AsyncClient
    from tenki_sandbox.aio import sandbox as aio_sandbox

    rpc = FakeControlRPC()
    host = FakeAsyncDataPlaneRPC()
    host.endpoint = "https://resumed.test"
    monkeypatch.setattr(aio_sandbox, "AsyncGrpcDataPlaneRPC", lambda *args: host)
    started, proceed = asyncio.Event(), asyncio.Event()
    resume = rpc.resume_session
    async def blocked(req):
        started.set()
        await proceed.wait()
        return await resume(req)

    rpc.create_session_credential = AsyncMock(side_effect=[paused(), grant()])
    rpc.resume_session = blocked
    sandbox = await AsyncClient(rpc=rpc).get("session-1")
    first = asyncio.create_task(sandbox.fs.remove("file"))
    await asyncio.wait_for(started.wait(), timeout=5)
    second = asyncio.create_task(sandbox.exec("true"))
    await asyncio.sleep(0)
    first.cancel()
    with pytest.raises(asyncio.CancelledError):
        await first
    proceed.set()
    assert (await second).ok
    assert len(host.run_starts) == len(rpc.requests["resume_session"]) == 1


def test_sync_lazy_read_checks_user_on_resumed_host(monkeypatch):
    from _fakes import FakeClientRPC
    from tenki_sandbox import Client
    from tenki_sandbox import sandbox as sync_sandbox

    rpc = FakeClientRPC()
    host = FakeProcessRPC()
    host.endpoint = "https://resumed.test"
    host.close = Mock()
    monkeypatch.setattr(sync_sandbox, "GrpcDataPlaneRPC", lambda *args: host)
    rpc.create_session_credential = Mock(side_effect=[grant(), paused(), grant(supported=False)])
    sandbox = Client(rpc=rpc).get("session-1")
    stream = sandbox.fs.read_stream("file", user="root")
    rpc.get_states = [pb.SESSION_STATE_PAUSED]
    sandbox.refresh()
    with pytest.raises(CapabilityUnavailableError):
        list(stream)


@pytest.mark.parametrize("user", [None, "root"])
async def test_missing_endpoint_never_dispatches_files_to_gateway(sdk, user):
    rpc = sdk.control()
    response = grant()
    response.data_plane_endpoint = ""
    rpc.create_session_credential = sdk.mock(return_value=response)
    rpc.remove = sdk.mock()
    sandbox = await sdk.call(sdk.client(rpc=rpc).get, "session-1")

    with pytest.raises(RuntimeError, match="sandbox data-plane endpoint unavailable"):
        await sdk.call(sandbox.fs.remove, "file", user=user)
    rpc.remove.assert_not_called()
    rpc.create_session_credential.assert_called_once()


@pytest.mark.parametrize("observed_by", ["refresh", "stream"])
async def test_wait_ready_discards_frame_after_pause_and_polls(sdk, host, observed_by):
    rpc = sdk.control()
    sandbox = await sdk.call(sdk.client(rpc=rpc).get, "session-1")
    await sdk.call(sandbox._apply_data_plane_response, host.endpoint, grant().credential, grant().route_status)
    rpc.get_states = [pb.SESSION_STATE_RUNNING]
    state = pb.SESSION_STATE_PAUSED
    if observed_by == "refresh":
        state = pb.SESSION_STATE_RUNNING
        rpc.get_states.insert(0, pb.SESSION_STATE_PAUSED)
    stale = pb.WaitSessionResponse(
        session=pb.SandboxSession(id=sandbox.id, state=state, name="retired"),
        data_plane_endpoint="https://stale.test",
        credential=grant().credential,
        route_status=pb.DATA_PLANE_ROUTE_STATUS_VERIFIED,
    )

    if sdk.asynchronous:
        async def frames(req, **kwargs):
            if observed_by == "refresh":
                await sandbox.refresh()
            yield stale
    else:
        def frames(req, **kwargs):
            if observed_by == "refresh":
                sandbox.refresh()
            yield stale

    rpc.wait_session = frames
    await sdk.call(sandbox.wait_ready, timeout=2)
    assert sandbox.state == "RUNNING" and sandbox.name != "retired"
    assert not rpc.get_states
    host.close.assert_called_once()
    assert sandbox._data_plane_credentials is sandbox._data_plane_rpc is None
    assert not sandbox._data_plane_endpoint_hints.current()
    assert not sandbox._file_user_supported and not sandbox._run_as_user_supported


@pytest.mark.parametrize("late_pause", [False, True])
async def test_late_renewal_cannot_overwrite_newer_grant(sdk, host, late_pause):
    rpc = sdk.control()
    sandbox = await sdk.call(sdk.client(rpc=rpc).get, "session-1")

    def late_reply():
        if late_pause:
            raise paused()
        old = grant(supported=False)
        old.data_plane_endpoint = "https://stale.test"
        return old

    if sdk.asynchronous:
        async def overlap(req):
            rpc.create_session_credential = sdk.mock(return_value=grant())
            await sandbox.fs.stat("file", user="root")
            return late_reply()
    else:
        def overlap(req):
            rpc.create_session_credential = sdk.mock(return_value=grant())
            sandbox.fs.stat("file", user="root")
            return late_reply()

    rpc.create_session_credential = overlap
    assert await sdk.call(sandbox._renew_data_plane) == ""
    host.close.assert_not_called()
    assert sandbox._data_plane_endpoint_hints.current() == host.endpoint
    assert sandbox._file_user_supported and sandbox._run_as_user_supported


@pytest.mark.parametrize("supported", [False, True])
async def test_named_follower_refreshes_after_plain_bootstrap(sdk, host, supported):
    rpc = sdk.control()
    rpc.create_session_credential = sdk.mock(side_effect=[grant(supported=False), grant(supported=supported)])
    sandbox = await sdk.call(sdk.client(rpc=rpc).get, "session-1")
    bootstrap = sandbox._bootstrap_operation
    if sdk.asynchronous:
        started, proceed = asyncio.Event(), asyncio.Event()

        async def blocked(refresh):
            started.set()
            await proceed.wait()
            return await bootstrap(refresh)

        sandbox._bootstrap_operation = blocked
        first = asyncio.create_task(sandbox.fs.stat("file"))
        await asyncio.wait_for(started.wait(), timeout=5)
        second = asyncio.create_task(sandbox.exec("true", user="root"))
        await asyncio.sleep(0)
        proceed.set()
        await first
        if supported:
            assert (await second).ok
        else:
            with pytest.raises(CapabilityUnavailableError):
                await second
    else:
        started, joined = threading.Event(), threading.Event()

        def blocked(refresh):
            started.set()
            assert joined.wait(5)
            return bootstrap(refresh)

        sandbox._bootstrap_operation = blocked
        with ThreadPoolExecutor(max_workers=2) as pool:
            first = pool.submit(sandbox.fs.stat, "file")
            assert started.wait(5)
            pending = sandbox._operation_credential
            result = pending.result

            def join():
                joined.set()
                return result()

            pending.result = join
            second = pool.submit(sandbox.exec, "true", user="root")
            first.result(timeout=5)
            if supported:
                assert second.result(timeout=5).ok
            else:
                with pytest.raises(CapabilityUnavailableError):
                    second.result(timeout=5)
    assert rpc.create_session_credential.call_count == 2
    assert len(host.run_starts) == int(supported)


async def test_named_follower_outlasts_plain_bootstraps(sdk, host):
    rpc = sdk.control()
    rpc.create_session_credential = sdk.mock(return_value=grant())
    sandbox = await sdk.call(sdk.client(rpc=rpc).get, "session-1")
    if sdk.asynchronous:
        loop = asyncio.get_running_loop()
        first, second = loop.create_future(), loop.create_future()
        sandbox._operation_credential = first
        follower = asyncio.create_task(sandbox.exec("true", user="root"))

        async def joined(waiters):
            while sandbox._operation_waiters < waiters:
                await asyncio.sleep(0)

        for waiters, pending, following in ((1, first, second), (2, second, None)):
            await asyncio.wait_for(joined(waiters), 5)
            # Another caller's plain bootstrap takes the slot just as this one finishes.
            sandbox._operation_credential = following
            pending.set_result(False)
        assert (await follower).ok
    else:
        first, second = Future(), Future()
        for pending, following in ((first, second), (second, None)):
            pending.result = lambda following=following: setattr(sandbox, "_operation_credential", following)
        sandbox._operation_credential = first
        assert sandbox.exec("true", user="root").ok
    assert rpc.create_session_credential.call_count == 1
    assert len(host.run_starts) == 1


async def test_not_ready_lookup_does_not_suppress_older_grant(sdk, host):
    rpc = sdk.control()
    sandbox = await sdk.call(sdk.client(rpc=rpc).get, "session-1")
    placing = pb.CreateSessionCredentialResponse(
        route_status=pb.DATA_PLANE_ROUTE_STATUS_NOT_READY,
        credential=pb.SessionCredential(credential="unplaced"),
    )
    await sdk.call(sandbox._apply_data_plane_response, "", placing.credential, placing.route_status, lookup=2)
    ready = grant()
    await sdk.call(
        sandbox._apply_data_plane_response,
        ready.data_plane_endpoint, ready.credential, ready.route_status, lookup=1,
    )
    assert sandbox._applied_lookup == 1
    assert sandbox._data_plane_rpc is host
    assert sandbox._file_user_supported and sandbox._run_as_user_supported


@pytest.mark.parametrize("still_paused", [False, True])
async def test_paused_refresh_that_crossed_a_resume_is_confirmed(sdk, host, still_paused):
    rpc = sdk.control()
    sandbox = await sdk.call(sdk.client(rpc=rpc).get, "session-1")
    rpc.create_session_credential = sdk.mock(side_effect=[paused(), grant()])
    rpc.get_states = [pb.SESSION_STATE_PAUSED, pb.SESSION_STATE_PAUSED if still_paused else pb.SESSION_STATE_RUNNING]
    get = rpc.get_session
    if sdk.asynchronous:
        async def crossed(req):
            rpc.get_session = get
            resp = await get(req)
            await sandbox.fs.stat("file")
            return resp
    else:
        def crossed(req):
            rpc.get_session = get
            resp = get(req)
            sandbox.fs.stat("file")
            return resp

    rpc.get_session = crossed
    info = await sdk.call(sandbox.refresh)
    assert info.state == ("PAUSED" if still_paused else "RUNNING")
    assert not rpc.get_states
    assert host.close.call_count == int(still_paused)
    assert sandbox._data_plane_rpc is (None if still_paused else host)


async def test_expired_credential_is_renewed_and_resumes_before_dispatch(sdk, host):
    rpc = sdk.control()
    expired = grant()
    expired.credential.expires_at.FromSeconds(1)
    rpc.create_session_credential = sdk.mock(return_value=expired)
    sandbox = await sdk.call(sdk.client(rpc=rpc).get, "session-1")
    await sdk.call(sandbox._renew_data_plane)

    rpc.create_session_credential = sdk.mock(side_effect=[paused(), grant()])
    await sdk.call(sandbox.fs.remove, "file")
    host.close.assert_called_once()
    host.remove.assert_called_once()
    assert len(rpc.requests["resume_session"]) == 1
    assert rpc.create_session_credential.call_count == 2


@pytest.mark.parametrize("write", ["extend", "update"])
@pytest.mark.parametrize(("crossed", "read_fails"), [(False, False), (True, False), (True, True)])
async def test_paused_write_response_retires_only_the_host_it_saw(sdk, host, write, crossed, read_fails):
    rpc = sdk.control()
    rpc.create_session_credential = sdk.mock(return_value=grant())
    sandbox = await sdk.call(sdk.client(rpc=rpc).get, "session-1")
    await sdk.call(sandbox.fs.stat, "file")
    response = pb.UpdateSessionResponse(session=pb.SandboxSession(id="session-1", state=pb.SESSION_STATE_PAUSED))
    if sdk.asynchronous:
        async def respond(req):
            if crossed:
                await sandbox._reset_data_plane()
                await sandbox._renew_data_plane()
            return response
    else:
        def respond(req):
            if crossed:
                sandbox._reset_data_plane()
                sandbox._renew_data_plane()
            return response
    rpc.extend_session = rpc.update_session = respond
    rpc.get_session = sdk.mock(
        return_value=pb.GetSessionResponse(session=pb.SandboxSession(id="session-1", state=pb.SESSION_STATE_RUNNING)),
        side_effect=FakeRPCError("PERMISSION_DENIED", "denied") if read_fails else None,
    )

    await sdk.call(getattr(sandbox, write), **({"additional": 60} if write == "extend" else {"tags": ["tag"]}))
    assert sandbox.state == ("RUNNING" if crossed else "PAUSED")
    assert sandbox._data_plane_rpc is (host if crossed else None)
    assert rpc.get_session.call_count == int(crossed)


@pytest.mark.parametrize("user", [None, "root"])
@pytest.mark.parametrize(
    "pending",
    [
        pb.CreateSessionCredentialResponse(
            route_status=pb.DATA_PLANE_ROUTE_STATUS_NOT_READY,
            credential=pb.SessionCredential(credential="unplaced"),
        ),
        FakeRPCError("FAILED_PRECONDITION", "session not RUNNING (state=CREATING)"),
    ],
    ids=["placing", "creating"],
)
async def test_operation_waits_for_a_starting_session(sdk, host, pending, user):
    rpc = sdk.control()
    rpc.create_session_credential = sdk.mock(side_effect=[pending, pending, grant()])
    sandbox = await sdk.call(sdk.client(rpc=rpc).get, "session-1")
    assert (await sdk.call(sandbox.fs.stat, "file", user=user)).size == len(b"contents")
    assert rpc.create_session_credential.call_count == 3
    assert not rpc.requests.get("resume_session")


async def test_operation_waits_out_a_pause_before_resuming(sdk, host):
    rpc = sdk.control()
    rpc.get_states = [pb.SESSION_STATE_PAUSED]
    pausing = FakeRPCError("FAILED_PRECONDITION", "session not RUNNING (state=PAUSING)")
    rpc.create_session_credential = sdk.mock(side_effect=[pausing, paused(), grant()])
    sandbox = await sdk.call(sdk.client(rpc=rpc).get, "session-1")
    assert (await sdk.call(sandbox.fs.stat, "file")).size == len(b"contents")
    assert len(rpc.requests["resume_session"]) == 1


@pytest.mark.parametrize("operation", ["stat", "exec"])
@pytest.mark.parametrize("user", [None, "root"])
async def test_terminated_session_fails_after_one_lookup(sdk, host, monkeypatch, operation, user):
    monkeypatch.setattr(sdk.module, "_DATA_PLANE_READY_TIMEOUT", 0.2)
    rpc = sdk.control()
    rpc.create_session_credential = sdk.mock(
        side_effect=FakeRPCError("FAILED_PRECONDITION", "session has been terminated")
    )
    sandbox = await sdk.call(sdk.client(rpc=rpc).get, "session-1")
    call = sandbox.exec if operation == "exec" else sandbox.fs.stat
    with pytest.raises(SessionTerminatedError):
        await sdk.call(call, "file", user=user)
    rpc.create_session_credential.assert_called_once()
    assert not rpc.requests.get("resume_session")


@pytest.mark.parametrize("operation", ["stat", "write_stream"])
async def test_failed_readiness_probe_raises_an_sdk_error(sdk, host, operation):
    rpc = sdk.control()
    unverified = grant()
    unverified.route_status = pb.DATA_PLANE_ROUTE_STATUS_UNSPECIFIED
    rpc.create_session_credential = sdk.mock(return_value=unverified)
    host.ensure_serving = sdk.mock(side_effect=FakeRPCError("UNAVAILABLE", "Connection reset"))
    sandbox = await sdk.call(sdk.client(rpc=rpc).get, "session-1")
    args = ("file", [b"data"]) if operation == "write_stream" else ("file",)
    with pytest.raises(UnavailableError, match="Connection reset"):
        await sdk.call(getattr(sandbox.fs, operation), *args)
    assert sandbox._data_plane_rpc is None


def test_sync_failed_bootstrap_is_not_joined_after_it_is_reported():
    from _fakes import FakeClientRPC
    from tenki_sandbox import Client

    rpc = FakeClientRPC()
    sandbox = Client(rpc=rpc).get("session-1")
    joinable = []

    def credential(req):
        # Runs as the failure is published, when a caller that saw it may already be retrying.
        sandbox._operation_credential.add_done_callback(lambda _: joinable.append(sandbox._operation_credential))
        raise FakeRPCError("PERMISSION_DENIED", "denied")

    rpc.create_session_credential = credential
    with pytest.raises(PermissionDeniedError):
        sandbox.fs.stat("file")
    assert joinable == [None]


def test_sync_unnamed_file_calls_resume_only_when_used(monkeypatch):
    from _fakes import FakeClientRPC
    from tenki_sandbox import Client
    from tenki_sandbox import sandbox as sync_sandbox

    rpc = FakeClientRPC()
    host = FakeProcessRPC()
    host.endpoint = "https://resumed.test"
    host.files["file"] = b"contents"
    monkeypatch.setattr(sync_sandbox, "GrpcDataPlaneRPC", lambda *args: host)
    rpc.create_session_credential = Mock(side_effect=[paused(), grant()])
    sandbox = Client(rpc=rpc).get("session-1")
    for value in vars(sandbox.fs).values():
        getattr(value, "__deepcopy__", None)
    stream = sandbox.fs.read_stream("file")
    rpc.create_session_credential.assert_not_called()
    assert b"".join(stream) == b"contents"
    assert len(rpc.requests["resume_session"]) == 1


def test_sync_warms_the_connection_again_after_a_reset(host_sync):
    sandbox, warmed = host_sync
    for _ in range(2):
        sandbox._apply_data_plane_response("https://resumed.test", grant().credential)
        assert warmed.acquire(timeout=5)
        sandbox._apply_data_plane_response("https://resumed.test", grant().credential)
        sandbox._reset_data_plane()
    assert not warmed.acquire(blocking=False)


@pytest.fixture
def host_sync(monkeypatch):
    from _fakes import FakeClientRPC
    from tenki_sandbox import Client
    from tenki_sandbox import sandbox as sync_sandbox

    warmed = threading.Semaphore(0)
    host = Mock(endpoint="https://resumed.test", stat=lambda *args, **kwargs: warmed.release())
    monkeypatch.setattr(sync_sandbox, "GrpcDataPlaneRPC", lambda *args: host)
    return Client(rpc=FakeClientRPC()).get("session-1"), warmed
