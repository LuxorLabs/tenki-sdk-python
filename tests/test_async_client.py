from __future__ import annotations

import asyncio
import dataclasses
import warnings

import pytest

from tenki_sandbox import (
    AsyncClient,
    AsyncSandbox,
    CommandTimeoutError,
    EgressHttpRule,
    InvalidAuthTokenError,
    InvalidStateError,
    MissingAuthTokenError,
    PauseFailedError,
    PauseWaitCancelledError,
    ResumeFailedError,
    ResumeWaitCancelledError,
    ResumeWaitTimeoutError,
    SandboxError,
    SandboxWarningCode,
    SandboxWarningNotification,
    SessionTerminatedError,
    UnavailableError,
    WaitReadyFailedError,
)
from tenki_sandbox._pb import pb
from tenki_sandbox.aio.data_plane import _AsyncDataPlaneEndpointHints
from tenki_sandbox.models import VolumeMount

from _async_fakes import FakeControlRPC, FakeRPCError, session
from _async_fakes import session as fake_session
from tenki_sandbox.errors import PermissionDeniedError, SandboxError, SnapshotNotFoundError


def test_async_client_requires_auth_without_injected_rpc(monkeypatch):
    monkeypatch.delenv("TENKI_AUTH_TOKEN", raising=False)
    monkeypatch.delenv("TENKI_API_KEY", raising=False)
    monkeypatch.delenv("LUXOR_AUTH_TOKEN", raising=False)
    monkeypatch.delenv("LUXOR_API_KEY", raising=False)
    with pytest.raises(MissingAuthTokenError):
        AsyncClient()


async def test_async_data_plane_endpoint_hint_resolution_is_singleflight():
    hints = _AsyncDataPlaneEndpointHints()
    calls = 0

    async def resolve():
        nonlocal calls
        calls += 1
        await asyncio.sleep(0.02)
        return "https://node.test"

    results = await asyncio.gather(
        *(hints.resolve(resolve) for _ in range(8))
    )

    assert calls == 1
    assert results == ["https://node.test"] * 8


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

    results = await asyncio.gather(
        *(hints.resolve(resolve) for _ in range(8)), return_exceptions=True
    )

    assert calls == 2
    assert sum(isinstance(result, RuntimeError) for result in results) == 1
    assert results.count("https://node.test") == 7


async def test_async_data_plane_endpoint_hints_are_isolated_per_session():
    first = _AsyncDataPlaneEndpointHints()
    second = _AsyncDataPlaneEndpointHints()
    first.remember("https://first.test")
    second.remember("https://second.test")

    assert first.current() == "https://first.test"
    assert second.current() == "https://second.test"

    first.clear()
    assert first.current() == ""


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
            dataclasses.replace(mount, state="DETACHED")
            for mount in sandbox.info.volume_mounts
        ),
    )
    assert sandbox._is_volume_detached("vol-1") is True


async def test_async_client_sandboxes_isolate_data_plane_endpoint_hints():
    client = AsyncClient(rpc=FakeControlRPC())
    first = await client.create(wait=False)
    second = await client.create(wait=False)

    first._data_plane_endpoint_hints.remember("https://node.test")

    assert second._data_plane_endpoint_hints.current() == ""


async def test_async_renew_data_plane_rejects_failed_route_endpoint():
    rpc = FakeControlRPC()

    async def create_session_credential(_req):
        return pb.CreateSessionCredentialResponse(
            data_plane_endpoint="https://dead.test",
            route_status=pb.DATA_PLANE_ROUTE_STATUS_FAILED,
        )

    rpc.create_session_credential = create_session_credential
    sandbox = await AsyncClient(rpc=rpc).create(wait=False)

    assert await sandbox._renew_data_plane() == ""
    assert sandbox._data_plane_rpc is None


async def test_async_refresh_hinted_data_plane_keeps_hint_after_failed_renewal():
    rpc = FakeControlRPC()

    async def create_session_credential(_req):
        return pb.CreateSessionCredentialResponse(
            data_plane_endpoint="https://dead.test",
            route_status=pb.DATA_PLANE_ROUTE_STATUS_FAILED,
        )

    rpc.create_session_credential = create_session_credential
    sandbox = await AsyncClient(rpc=rpc).create(wait=False)
    data_plane = object()
    sandbox._data_plane_rpc = data_plane
    sandbox._data_plane_from_hint = True

    await sandbox._refresh_hinted_data_plane(data_plane)

    assert sandbox._data_plane_from_hint is True


async def test_async_verify_serving_discards_failed_rpc():
    class FailingDataPlaneRPC:
        closed = False

        async def ensure_serving(self, _session_id):
            raise FakeRPCError("UNAVAILABLE")

        async def close(self):
            self.closed = True

    sandbox = await AsyncClient(rpc=FakeControlRPC()).create(wait=False)
    data_plane = FailingDataPlaneRPC()
    class CredentialManager:
        stopped = False

        def stop(self):
            self.stopped = True

    credentials = CredentialManager()
    sandbox._data_plane_rpc = data_plane
    sandbox._data_plane_credentials = credentials

    with pytest.raises(FakeRPCError):
        await sandbox._verify_serving()

    assert data_plane.closed is True
    assert sandbox._data_plane_rpc is None
    assert credentials.stopped is True
    assert sandbox._data_plane_credentials is None


@pytest.mark.parametrize("auth_token", ["ory_st_test", "cookie:session-token"])
@pytest.mark.parametrize("rpc", [None, object()])
def test_async_client_rejects_invalid_auth_tokens(auth_token, rpc):
    with pytest.raises(InvalidAuthTokenError):
        AsyncClient(auth_token=auth_token, rpc=rpc)


@pytest.mark.parametrize("rpc", [None, object()])
def test_async_client_accepts_api_key_as_an_alias_for_auth_token(rpc, monkeypatch):
    monkeypatch.delenv("TENKI_AUTH_TOKEN", raising=False)
    monkeypatch.delenv("TENKI_API_KEY", raising=False)
    monkeypatch.delenv("LUXOR_AUTH_TOKEN", raising=False)
    monkeypatch.delenv("LUXOR_API_KEY", raising=False)

    assert AsyncClient(api_key="tk_alias", rpc=rpc).auth_token == "tk_alias"


def test_async_auth_token_wins_over_the_api_key_alias():
    assert AsyncClient(auth_token="tk_one", api_key="tk_two", rpc=object()).auth_token == "tk_one"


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


async def test_async_sandbox_create_forwards_https_interception_and_http_rules(monkeypatch):
    rpc = FakeControlRPC()
    client = AsyncClient(rpc=rpc)
    monkeypatch.setattr("tenki_sandbox.aio.client.AsyncClient", lambda **_kwargs: client)

    async with await AsyncSandbox.create(
        wait=False,
        allow_domains=["github.com"],
        intercept_https=True,
        http_rules=[EgressHttpRule(domains=("github.com",), methods=("POST",), path_prefix="/o/")],
    ):
        egress = rpc.requests["create_session"][-1].egress
        assert egress.intercept_https is True
        assert list(egress.http_rules[0].methods) == ["POST"]
        assert egress.http_rules[0].prefix == "/o/"

    with pytest.raises(ValueError, match="only one of"):
        await AsyncClient(rpc=FakeControlRPC()).create(
            wait=False,
            allow_domains=["github.com"],
            intercept_https=True,
            http_rules=[EgressHttpRule(domains=("github.com",), path_exact="/a", path_regex="b")],
        )


async def test_async_create_forwards_egress_policies(monkeypatch):
    rpc = FakeControlRPC()
    client = AsyncClient(rpc=rpc)
    await client.create(wait=False, egress_policies=["registries", "github-read"], allow_domains=["pypi.org"])
    req = rpc.requests["create_session"][-1]
    assert list(req.egress_policies) == ["registries", "github-read"]
    assert list(req.egress.allow_domains) == ["pypi.org"]

    monkeypatch.setattr("tenki_sandbox.aio.client.AsyncClient", lambda **_kwargs: client)
    async with await AsyncSandbox.create(wait=False, egress_policies=["registries"]):
        names_only = rpc.requests["create_session"][-1]
        assert list(names_only.egress_policies) == ["registries"]
        assert not names_only.HasField("egress")


async def test_async_get_session_metrics_maps_optional_values_and_window():
    rpc = FakeControlRPC()
    metrics = await AsyncClient(rpc=rpc).get_session_metrics("session-1", window=300)

    assert rpc.requests["get_session_metrics"][-1].window.seconds == 300
    assert metrics.cpu.average_cores is None
    assert metrics.cpu.sample_count == 3


async def test_async_sandbox_metrics_uses_its_session_id():
    rpc = FakeControlRPC()
    sandbox = await AsyncClient(rpc=rpc).get("session-1")
    metrics = await sandbox.metrics()

    assert metrics.session_id == "session-1"
    assert rpc.requests["get_session_metrics"][-1].session_id == "session-1"


async def test_async_get_session_cost_maps_unset_optional_values():
    rpc = FakeControlRPC()
    cost = await AsyncClient(rpc=rpc).get_session_cost("session-1")

    assert rpc.requests["get_session_cost"][-1].session_id == "session-1"
    assert cost.session_id == "session-1"
    assert cost.status == "ACCRUING"
    assert cost.total_usd is None
    assert cost.as_of is None
    assert cost.lines[0].item == "CPU"
    assert cost.lines[0].unit == "VCPU_SECOND"
    assert cost.lines[0].amount_usd == "0.0024"
    assert cost.lines[0].ended_at is None


async def test_async_batch_get_session_costs_returns_costs_and_missing_ids():
    rpc = FakeControlRPC()
    result = await AsyncClient(rpc=rpc).batch_get_session_costs(
        ["session-1", "session-2"], workspace_id=" ws-1 "
    )

    req = rpc.requests["batch_get_session_costs"][-1]
    assert list(req.session_ids) == ["session-1", "session-2"]
    assert req.workspace_id == "ws-1"
    assert [cost.session_id for cost in result.costs] == ["session-1"]
    assert result.costs[0].status == "FINAL"
    assert result.costs[0].total_usd == "0.5"
    assert result.missing_session_ids == ("session-2",)


async def test_async_sandbox_cost_uses_its_session_id():
    rpc = FakeControlRPC()
    sandbox = await AsyncClient(rpc=rpc).get("session-1")
    cost = await sandbox.cost()

    assert cost.session_id == "session-1"
    assert rpc.requests["get_session_cost"][-1].session_id == "session-1"


async def test_async_create_retains_and_emits_warnings_once():
    rpc = _rpc_with_create_warning(FakeControlRPC())
    emitted = []

    sandbox = await AsyncClient(rpc=rpc, warning_handler=emitted.append).create(wait=False)

    assert sandbox.warnings[0].code == SandboxWarningCode.STICKY_OVERRIDES_MAX_DURATION
    assert emitted == list(sandbox.warnings)


async def test_async_create_default_warning_handler_is_safe_with_warnings_as_errors():
    rpc = _rpc_with_create_warning(FakeControlRPC())

    with warnings.catch_warnings():
        warnings.simplefilter("error", SandboxWarningNotification)
        sandbox = await AsyncClient(rpc=rpc).create(wait=False)

    assert sandbox.warnings[0].message == "sticky overrides max_duration"


async def test_async_create_default_warning_handler_uses_the_caller_module_for_filters():
    rpc = _rpc_with_create_warning(FakeControlRPC())

    with warnings.catch_warnings(record=True) as captured:
        warnings.filterwarnings(
            "ignore", category=SandboxWarningNotification, module=__name__
        )
        await AsyncClient(rpc=rpc).create(wait=False)

    assert not captured


async def test_async_sandbox_create_default_warning_handler_uses_the_caller_module_and_owns_client(
    monkeypatch,
):
    rpc = _rpc_with_create_warning(FakeControlRPC())
    client = AsyncClient(rpc=rpc)
    monkeypatch.setattr("tenki_sandbox.aio.client.AsyncClient", lambda **_kwargs: client)

    with warnings.catch_warnings(record=True) as captured:
        warnings.filterwarnings(
            "ignore", category=SandboxWarningNotification, module=__name__
        )
        async with await AsyncSandbox.create(wait=False) as sandbox:
            assert sandbox._client is client
            assert sandbox._owns_client
            assert sandbox.warnings[0].message == "sticky overrides max_duration"

    assert not captured
    assert rpc.closed


async def test_async_sandbox_create_ignores_custom_warning_handler_errors(
    monkeypatch, caplog
):
    rpc = _rpc_with_create_warning(FakeControlRPC())

    def warning_handler(_warning):
        raise RuntimeError("handler failed")

    client = AsyncClient(rpc=rpc, warning_handler=warning_handler)
    monkeypatch.setattr("tenki_sandbox.aio.client.AsyncClient", lambda **_kwargs: client)

    with caplog.at_level("ERROR", logger="tenki_sandbox"):
        async with await AsyncSandbox.create(wait=False) as sandbox:
            assert sandbox._client is client
            assert sandbox._owns_client
            assert sandbox.warnings[0].message == "sticky overrides max_duration"

    assert "sandbox warning handler failed" in caplog.messages
    assert rpc.closed


async def test_async_create_default_warning_handler_and_suppression():
    rpc = _rpc_with_create_warning(FakeControlRPC())
    with pytest.warns(SandboxWarningNotification, match="sticky overrides max_duration"):
        await AsyncClient(rpc=rpc).create(wait=False)

    with warnings.catch_warnings(record=True) as captured:
        warnings.simplefilter("always")
        await AsyncClient(rpc=rpc, warning_handler=None).create(wait=False)
    assert not captured


def _rpc_with_create_warning(rpc):
    original_create = rpc.create_session

    async def create_session(req):
        response = await original_create(req)
        response.warnings.add(
            code=pb.SANDBOX_WARNING_CODE_STICKY_OVERRIDES_MAX_DURATION,
            message="sticky overrides max_duration",
        )
        return response

    rpc.create_session = create_session
    return rpc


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
        await AsyncClient(rpc=rpc).create(
            workspace_id="ws-1", wait=True, timeout=0
        )

    assert exc_info.value.sandbox.id == "session-1"
    await exc_info.value.sandbox.close()
    assert rpc.requests["terminate_session"][-1].session_id == "session-1"


async def test_async_create_terminal_wait_failure_is_not_wrapped():
    rpc = FakeControlRPC()
    rpc.wait_states = [pb.SESSION_STATE_TERMINATED]

    with pytest.raises(RuntimeError, match="terminal state") as exc_info:
        await AsyncClient(rpc=rpc).create(
            workspace_id="ws-1", wait=True, timeout=0
        )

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


@pytest.mark.parametrize("code,message,recover", [
    ('UNIMPLEMENTED', 'not implemented', True),
    ('UNAVAILABLE', 'service unavailable', True),
    ('DEADLINE_EXCEEDED', 'upstream deadline', True),
    ('INTERNAL', 'REFUSED_STREAM', True),
    ('INTERNAL', 'GOAWAY', True),
    ('INTERNAL', 'stream reset', True),
    ('INTERNAL', 'stream error', True),
    ('INTERNAL', 'NGHTTP2_INTERNAL_ERROR', True),
    ('INTERNAL', 'ECONNRESET', True),
    ('INTERNAL', 'connection reset by peer', True),
    ('INTERNAL', 'socket hang up', True),
    ('INTERNAL', 'unexpected EOF', True),
    ('INTERNAL', 'stream closed before headers', True),
    ('INTERNAL', 'server closed', True),
    ('INTERNAL', 'transport closing', True),
    ('INTERNAL', 'upstream request timeout', True),
    ('ABORTED', 'REFUSED_STREAM', True),
    ('ABORTED', 'GOAWAY', True),
    ('ABORTED', 'stream reset', True),
    ('ABORTED', 'stream error', True),
    ('ABORTED', 'NGHTTP2_INTERNAL_ERROR', True),
    ('ABORTED', 'ECONNRESET', True),
    ('ABORTED', 'connection reset by peer', True),
    ('ABORTED', 'socket hang up', True),
    ('ABORTED', 'unexpected EOF', True),
    ('ABORTED', 'stream closed before headers', True),
    ('ABORTED', 'server closed', True),
    ('ABORTED', 'transport closing', True),
    ('ABORTED', 'upstream request timeout', True),
    ('UNKNOWN', 'REFUSED_STREAM', True),
    ('UNKNOWN', 'GOAWAY', True),
    ('UNKNOWN', 'stream reset', True),
    ('UNKNOWN', 'stream error', True),
    ('UNKNOWN', 'NGHTTP2_INTERNAL_ERROR', True),
    ('UNKNOWN', 'ECONNRESET', True),
    ('UNKNOWN', 'connection reset by peer', True),
    ('UNKNOWN', 'socket hang up', True),
    ('UNKNOWN', 'unexpected EOF', True),
    ('UNKNOWN', 'stream closed before headers', True),
    ('UNKNOWN', 'server closed', True),
    ('UNKNOWN', 'transport closing', True),
    ('UNKNOWN', 'upstream request timeout', True),
    ('PERMISSION_DENIED', 'NGHTTP2_INTERNAL_ERROR', False),
    ('UNAUTHENTICATED', 'NGHTTP2_INTERNAL_ERROR', False),
    ('CANCELLED', 'NGHTTP2_INTERNAL_ERROR', True),
    ('INTERNAL', 'Received RST_STREAM with error code 2', True),
    ('UNKNOWN', 'Stream removed', True),
    ('UNKNOWN', 'Socket closed', True),
    ('INTERNAL', 'protocol error: missing status', True),
    ('UNKNOWN', 'protocol error: no Grpc-Status trailer: unexpected EOF', True),
    ('INTERNAL', 'http2: client connection lost', True),
    ('INTERNAL', 'http2: timeout awaiting response headers', True),
    ('CANCELLED', 'http/2 stream closed with error code CANCEL (0x8)', True),
    ('INVALID_ARGUMENT', 'protocol error: incomplete envelope: http2: server sent GOAWAY and closed the connection', True),
    ('INVALID_ARGUMENT', 'invalid session id', False),
    ('CANCELLED', 'application failure', False),
    ('RESOURCE_EXHAUSTED', 'http/2 connection closed with error code ENHANCE_YOUR_CALM (0xb), too_many_pings, doubled the interval', True),
    ('RESOURCE_EXHAUSTED', 'REFUSED_STREAM', True),
    ('PERMISSION_DENIED', 'GOAWAY', True),
    ('RESOURCE_EXHAUSTED', 'rate limit exceeded', False),
    ('INTERNAL', 'http2: client conn is closed', True),
    ('INVALID_ARGUMENT', 'NGHTTP2_INTERNAL_ERROR', False),
    ('RESOURCE_EXHAUSTED', 'NGHTTP2_INTERNAL_ERROR', False),
    ('NOT_FOUND', 'NGHTTP2_INTERNAL_ERROR', False),
    ('INTERNAL', 'application failure', False),
    ('ABORTED', 'application failure', False),
    ('UNKNOWN', 'application failure', False),
])
async def test_wait_ready_transport_recovery(code, message, recover):
    class BrokenWaitRPC(FakeControlRPC):
        def wait_session(self, req, **kwargs):
            async def stream():
                raise FakeRPCError(code, message)
                yield
            return stream()

    rpc = BrokenWaitRPC()
    rpc.get_states = [pb.SESSION_STATE_RUNNING]
    sandbox = await AsyncClient(rpc=rpc).create(workspace_id="ws-1", wait=False)
    if recover:
        await sandbox.wait_ready(timeout=1)
        assert sandbox.state == "RUNNING"
        assert len(rpc.requests["get_session"]) == 1
    else:
        with pytest.raises(Exception):
            await sandbox.wait_ready(timeout=1)
        assert not rpc.requests.get("get_session")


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
            raise FakeRPCError("NOT_FOUND")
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


async def test_async_pause_keeps_polling_through_an_unavailable_poll(monkeypatch):
    rpc = FakeControlRPC()
    rpc.get_states = [pb.SESSION_STATE_PAUSED]
    calls = _flaky_async_get_session(
        rpc, FakeRPCError("UNAVAILABLE", "HTTP status 503 Service Unavailable")
    )
    sandbox = await AsyncClient(rpc=rpc).create(workspace_id="ws-1", wait=False)
    monkeypatch.setattr("tenki_sandbox.aio.sandbox.asyncio.sleep", _no_sleep)

    await sandbox.pause()

    assert sandbox.state == "PAUSED"
    assert len(calls) == 2


async def test_async_wait_paused_fails_fast_on_other_poll_errors(monkeypatch):
    rpc = FakeControlRPC()
    calls = _flaky_async_get_session(rpc, FakeRPCError("PERMISSION_DENIED", "denied"))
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


class _ClosableDataPlane:
    closed = False

    async def close(self):
        self.closed = True


async def test_async_resume_retries_unavailable_with_backoff(monkeypatch):
    rpc = FakeControlRPC()
    sandbox = await AsyncClient(rpc=rpc).create(workspace_id="ws-1", wait=False)
    torn_down = "paused source is still being torn down, retry shortly"
    _script_async_resume(
        rpc,
        [
            FakeRPCError("UNAVAILABLE", torn_down),
            FakeRPCError("UNAVAILABLE", torn_down),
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
    _script_async_resume(
        rpc, [FakeRPCError("UNAVAILABLE", f"torn down #{n}") for n in range(100)]
    )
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
    _script_async_resume(rpc, [FakeRPCError("PERMISSION_DENIED", "denied")])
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


async def test_async_create_skips_failed_data_plane_route():
    # A FAILED route carries a dead endpoint; must NOT be cached, so first use
    # re-bootstraps via CreateSessionCredential instead of routing to the corpse.
    rpc = FakeControlRPC(data_plane_endpoint="http://dead.test")
    rpc.create_route_status = pb.DATA_PLANE_ROUTE_STATUS_FAILED
    sandbox = await AsyncClient(rpc=rpc).create(workspace_id="ws-1", wait=False)
    assert sandbox._data_plane_rpc is None
    assert sandbox._data_plane_verified is False


async def test_async_create_binds_verified_data_plane_route():
    rpc = FakeControlRPC(data_plane_endpoint="http://data-plane.test")
    rpc.create_route_status = pb.DATA_PLANE_ROUTE_STATUS_VERIFIED
    sandbox = await AsyncClient(rpc=rpc).create(workspace_id="ws-1", wait=False)
    assert sandbox._data_plane_rpc is not None
    assert sandbox._data_plane_verified is True


async def test_async_wait_ready_primes_data_plane_from_stream():
    rpc = FakeControlRPC()
    rpc.wait_states = [pb.SESSION_STATE_CREATING, pb.SESSION_STATE_RUNNING]
    rpc.wait_data_plane_endpoint = "http://data-plane.test"
    rpc.wait_data_plane_credential = pb.SessionCredential(
        credential="wait-session-credential"
    )
    rpc.wait_route_status = pb.DATA_PLANE_ROUTE_STATUS_VERIFIED
    sandbox = await AsyncClient(rpc=rpc).create(workspace_id="ws-1", wait=True, timeout=5)
    assert sandbox._data_plane_rpc is not None
    assert sandbox._data_plane_credentials.current() == "wait-session-credential"
    assert sandbox._data_plane_verified is True


async def test_async_sandbox_update_normalizes_tags():
    rpc = FakeControlRPC()
    sb = await AsyncClient(rpc=rpc).create(workspace_id="ws-1", wait=False)

    await sb.update(tags=["  Nightly ", "GPU", "  "])
    req = rpc.requests["update_session"][-1]
    assert list(req.tags) == ["nightly", "gpu"]
    assert req.clear_tags is False

    await sb.update(tags=["   "])  # all-whitespace normalizes to empty -> clear
    req = rpc.requests["update_session"][-1]
    assert list(req.tags) == []
    assert req.clear_tags is True


async def test_async_sandbox_update_maps_max_duration_with_sticky_false():
    rpc = FakeControlRPC()
    sandbox = await AsyncClient(rpc=rpc).create(wait=False)

    await sandbox.update(sticky=False, max_duration=90.5)

    req = rpc.requests["update_session"][-1]
    assert req.HasField("sticky")
    assert req.sticky is False
    assert req.max_duration.seconds == 90
    assert req.max_duration.nanos == 500_000_000


@pytest.mark.parametrize("max_duration", [0, -1])
async def test_async_sandbox_update_rejects_nonpositive_max_duration_before_rpc(
    max_duration,
):
    rpc = FakeControlRPC()
    sandbox = await AsyncClient(rpc=rpc).create(wait=False)

    with pytest.raises(ValueError, match="max_duration must be greater than zero"):
        await sandbox.update(sticky=False, max_duration=max_duration)

    assert "update_session" not in rpc.requests


async def test_async_sandbox_update_requires_sticky_with_max_duration_before_rpc():
    rpc = FakeControlRPC()
    sandbox = await AsyncClient(rpc=rpc).create(wait=False)

    with pytest.raises(
        ValueError, match="sticky must be set when max_duration is provided"
    ):
        await sandbox.update(max_duration=90)

    assert "update_session" not in rpc.requests


async def test_async_sandbox_update_retains_warnings_and_is_safe_with_warnings_as_errors():
    rpc = FakeControlRPC()
    original_update = rpc.update_session

    async def update_session(req):
        response = await original_update(req)
        response.warnings.add(
            code=pb.SANDBOX_WARNING_CODE_STICKY_OVERRIDES_IDLE_TIMEOUT,
            message="sticky overrides idle timeout",
        )
        return response

    rpc.update_session = update_session
    sandbox = await AsyncClient(rpc=rpc).create(wait=False)

    with warnings.catch_warnings():
        warnings.simplefilter("error", SandboxWarningNotification)
        await sandbox.update(sticky=True)

    assert sandbox.warnings[-1].code == SandboxWarningCode.STICKY_OVERRIDES_IDLE_TIMEOUT
    assert sandbox.warnings[-1].message == "sticky overrides idle timeout"


async def test_async_sandbox_update_ignores_custom_warning_handler_errors(caplog):
    rpc = FakeControlRPC()
    original_update = rpc.update_session

    async def update_session(req):
        response = await original_update(req)
        response.warnings.add(
            code=pb.SANDBOX_WARNING_CODE_MAX_DURATION_CAPPED,
            message="max duration capped",
        )
        return response

    def warning_handler(_warning):
        raise RuntimeError("handler failed")

    rpc.update_session = update_session
    sandbox = await AsyncClient(rpc=rpc, warning_handler=warning_handler).create(
        wait=False
    )
    with caplog.at_level("ERROR", logger="tenki_sandbox"):
        await sandbox.update(sticky=False)

    assert sandbox.warnings[-1].code == SandboxWarningCode.MAX_DURATION_CAPPED
    assert "sandbox warning handler failed" in caplog.messages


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
            raise FakeRPCError("ABORTED", "resume failed, session is PAUSED: restore timed out")

    sandbox = await AsyncClient(rpc=FailedResumeRPC()).create(workspace_id="ws-1", wait=False)

    with pytest.raises(ResumeFailedError, match="restore timed out"):
        await sandbox.resume()


async def test_async_resume_raises_resume_wait_timeout_error_at_deadline():
    class SlowResumeRPC(FakeControlRPC):
        async def resume_session(self, req):
            self._record("resume_session", req)
            raise FakeRPCError("DEADLINE_EXCEEDED", "Deadline Exceeded")

    sandbox = await AsyncClient(rpc=SlowResumeRPC()).create(workspace_id="ws-1", wait=False)

    with pytest.raises(ResumeWaitTimeoutError, match="may still be resuming") as exc_info:
        await sandbox.resume()
    assert isinstance(exc_info.value, TimeoutError)
    with pytest.raises(CommandTimeoutError):
        await sandbox.resume_async()


async def test_async_who_am_i():
    rpc = FakeControlRPC()
    client = AsyncClient(rpc=rpc)
    ident = await client.who_am_i()
    assert ident.owner_id == "user-1"


async def test_async_list_ci_runner_sizes():
    sizes = await AsyncClient(rpc=FakeControlRPC()).list_ci_runner_sizes()
    assert sizes.default_runs_on_label == "tenki-small-2c-4g"
    assert sizes.sizes[0].memory_gib == 4


async def test_async_get_usage():
    rpc = FakeControlRPC()
    limits = await AsyncClient(rpc=rpc).get_usage()
    req = rpc.requests["get_workspace_sandbox_usage"][-1]
    assert req.workspace_id == ""
    assert [(l.key, l.unit, l.current, l.max) for l in limits] == [
        ("max_concurrent_jobs", "count", 2, 10),
        ("max_concurrent_vcpus", "count", 12, 250),
        ("max_concurrent_memory", "bytes", 24 * 1024**3, 500 * 1024**3),
        ("snapshot_storage", "bytes", 1024, None),  # unset max -> None (unlimited)
    ]


async def test_async_list_and_get():
    rpc = FakeControlRPC()
    client = AsyncClient(rpc=rpc)
    sandboxes = await client.list()
    assert [sandbox.id for sandbox in sandboxes] == ["session-1", "session-2"]
    assert all(isinstance(sandbox, AsyncSandbox) for sandbox in sandboxes)
    assert [req.page_token for req in rpc.requests["list_workspace_sandboxes"]] == [
        "",
        "next",
    ]
    assert rpc.requests["list_workspace_sandboxes"][-1].workspace_id == ""
    got = await client.get("session-1")
    assert got.id == "session-1"


async def test_async_list_accepts_explicit_service_token_workspace():
    rpc = FakeControlRPC()
    await AsyncClient(rpc=rpc).list(workspace_id="  workspace-1  ")
    assert rpc.requests["list_workspace_sandboxes"][-1].workspace_id == "workspace-1"


async def test_async_client_close_awaits_rpc_close():
    rpc = FakeControlRPC()
    client = AsyncClient(rpc=rpc)
    await client.close()
    assert rpc.closed


@pytest.mark.asyncio
async def test_async_sandbox_create_closes_owned_client_when_create_fails(monkeypatch):
    rpc = FakeControlRPC()

    async def boom(_req):
        raise FakeRPCError("UNAVAILABLE")

    rpc.create_session = boom
    client = AsyncClient(rpc=rpc)
    monkeypatch.setattr("tenki_sandbox.aio.client.AsyncClient", lambda **_kwargs: client)

    with pytest.raises(SandboxError):
        await AsyncSandbox.create(wait=False)

    assert rpc.closed, "owned client leaked when create failed"


@pytest.mark.asyncio
async def test_async_sandbox_create_keeps_owned_client_open_for_wait_failure(monkeypatch):
    # The sandbox exists server-side and rides out on the error, so the caller
    # still needs a live channel to terminate it through.
    rpc = FakeControlRPC()
    def fail_wait(req, **kwargs):
        raise FakeRPCError("PERMISSION_DENIED")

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


@pytest.mark.parametrize("elapsed", [0.75, 1.25])
async def test_wait_ready_preserves_remaining_budget(monkeypatch, elapsed):
    from types import SimpleNamespace
    from unittest.mock import AsyncMock
    import tenki_sandbox.aio.sandbox as module

    rpc = FakeControlRPC()
    sandbox = await AsyncClient(rpc=rpc).create(workspace_id="ws-1", wait=False)
    clock = iter([0, elapsed, elapsed])
    monkeypatch.setattr(module, "time", SimpleNamespace(monotonic=lambda: next(clock)))
    stream = AsyncMock(side_effect=FakeRPCError("UNAVAILABLE"))
    poll = AsyncMock()
    monkeypatch.setattr(sandbox, "_wait_ready_stream", stream)
    monkeypatch.setattr(sandbox, "_wait_ready_poll", poll)
    if elapsed < 1:
        await sandbox.wait_ready(timeout=1)
        poll.assert_called_once_with(0.25)
    else:
        with pytest.raises(Exception):
            await sandbox.wait_ready(timeout=1)
        poll.assert_not_called()


@pytest.mark.parametrize("code", ["NOT_FOUND", "UNAVAILABLE", "DEADLINE_EXCEEDED", "PERMISSION_DENIED", "UNAUTHENTICATED", "CANCELLED", "RESOURCE_EXHAUSTED"])
async def test_wait_ready_poll_tolerates_transient_errors(code):
    rpc = FakeControlRPC()
    rpc.wait_unimplemented = True
    original_get = rpc.get_session
    calls = 0

    async def get_session(req):
        nonlocal calls
        calls += 1
        if calls == 1:
            raise FakeRPCError(code)
        return await original_get(req)

    rpc.get_session = get_session
    sandbox = await AsyncClient(rpc=rpc).create(workspace_id="ws-1", wait=False)
    if code in {"NOT_FOUND", "UNAVAILABLE", "DEADLINE_EXCEEDED"}:
        await sandbox.wait_ready(timeout=2)
        assert sandbox.state == "RUNNING"
        assert calls == 2
    else:
        with pytest.raises(Exception):
            await sandbox.wait_ready(timeout=2)
        assert calls == 1


@pytest.mark.parametrize("states", [[], [pb.SESSION_STATE_CREATING]])
async def test_wait_ready_recovers_clean_stream_close(states):
    rpc = FakeControlRPC()
    rpc.wait_states = states
    sandbox = await AsyncClient(rpc=rpc).create(workspace_id="ws-1", wait=False)
    await sandbox.wait_ready(timeout=1)
    assert sandbox.state == "RUNNING"
    assert len(rpc.requests["get_session"]) == 1


@pytest.mark.parametrize("code", ["INTERNAL", "ABORTED", "UNKNOWN", "PERMISSION_DENIED", "CANCELLED"])
@pytest.mark.parametrize("cause", [FakeRPCError("DEADLINE_EXCEEDED"), TimeoutError("upstream deadline"), RuntimeError("GOAWAY"), RuntimeError("application timeout")])
async def test_wait_ready_classifies_wrapped_transport_errors(code, cause):
    rpc = FakeControlRPC()
    def fail(req, **kwargs):
        raise FakeRPCError(code) from cause
    rpc.wait_session = fail
    sandbox = await AsyncClient(rpc=rpc).create(workspace_id="ws-1", wait=False)
    # GOAWAY is a connection failure under any code; the rest needs a transport-ambiguous code.
    recover = str(cause) == "GOAWAY" or (
        code in {"INTERNAL", "ABORTED", "UNKNOWN", "CANCELLED"} and str(cause) != "application timeout"
    )
    if recover:
        await sandbox.wait_ready(timeout=1)
        assert sandbox.state == "RUNNING"
        assert len(rpc.requests["get_session"]) == 1
    else:
        with pytest.raises(Exception):
            await sandbox.wait_ready(timeout=1)
        assert not rpc.requests.get("get_session")


@pytest.mark.parametrize("states", [[], [pb.SESSION_STATE_CREATING]])
async def test_wait_ready_clean_close_after_budget_raises_timeout(monkeypatch, states):
    from types import SimpleNamespace
    import tenki_sandbox.aio.sandbox as module

    rpc = FakeControlRPC()
    rpc.wait_states = states
    sandbox = await AsyncClient(rpc=rpc).create(workspace_id="ws-1", wait=False)
    clock = iter([0, 1.25])
    monkeypatch.setattr(module, "time", SimpleNamespace(monotonic=lambda: next(clock)))
    with pytest.raises(TimeoutError):
        await sandbox.wait_ready(timeout=1)
    assert not rpc.requests.get("get_session")


def _chained(outer, cause):
    outer.__cause__ = cause
    return outer


def _rpc_error(code, message):
    error = FakeRPCError(code)
    error.args = (message,)
    return error


@pytest.mark.parametrize("make_error,recover", [
    (lambda: _chained(SandboxError("injected unavailable"), FakeRPCError("UNAVAILABLE")), True),
    (lambda: _chained(SnapshotNotFoundError("snapshot not found"), FakeRPCError("NOT_FOUND")), True),
    (lambda: _rpc_error("INTERNAL", "Received RST_STREAM with error code 2"), True),
    (lambda: _chained(PermissionDeniedError("denied"), FakeRPCError("PERMISSION_DENIED")), False),
])
async def test_wait_ready_poll_classifies_mapped_errors(make_error, recover):
    rpc = FakeControlRPC()
    rpc.wait_unimplemented = True
    original_get = rpc.get_session
    calls = 0

    async def get_session(req):
        nonlocal calls
        calls += 1
        if calls == 1:
            raise make_error()
        return await original_get(req)

    rpc.get_session = get_session
    sandbox = await AsyncClient(rpc=rpc).create(workspace_id="ws-1", wait=False)
    if recover:
        await sandbox.wait_ready(timeout=2)
        assert sandbox.state == "RUNNING"
        assert calls == 2
    else:
        with pytest.raises(PermissionDeniedError):
            await sandbox.wait_ready(timeout=2)
        assert calls == 1


async def test_wait_ready_poll_bounds_rpc_by_remaining_budget():
    rpc = FakeControlRPC()
    rpc.wait_unimplemented = True
    rpc._accepts_call_timeout = True
    original_get = rpc.get_session
    timeouts = []

    async def get_session(req, **kwargs):
        timeouts.append(kwargs.get("timeout"))
        return await original_get(req)

    rpc.get_session = get_session
    sandbox = await AsyncClient(rpc=rpc).create(workspace_id="ws-1", wait=False)
    await sandbox.wait_ready(timeout=1)
    assert timeouts and 0 < timeouts[0] <= 1


async def test_wait_ready_timeout_reports_last_poll_error():
    rpc = FakeControlRPC()
    rpc.wait_unimplemented = True

    async def get_session(req):
        raise _rpc_error("UNAVAILABLE", "edge unreachable")

    rpc.get_session = get_session
    sandbox = await AsyncClient(rpc=rpc).create(workspace_id="ws-1", wait=False)
    with pytest.raises(TimeoutError, match="edge unreachable"):
        await sandbox.wait_ready(timeout=0.3)


@pytest.mark.parametrize("budget,unary_timeout,cap", [(60, None, 10), (60, 2, 2), (1, None, 1)])
async def test_wait_ready_poll_caps_each_attempt(budget, unary_timeout, cap):
    rpc = FakeControlRPC()
    rpc.wait_unimplemented = True
    rpc._accepts_call_timeout = True
    rpc._timeout = unary_timeout
    original_get = rpc.get_session
    timeouts = []

    async def get_session(req, **kwargs):
        timeouts.append(kwargs.get("timeout"))
        return await original_get(req)

    rpc.get_session = get_session
    sandbox = await AsyncClient(rpc=rpc).create(workspace_id="ws-1", wait=False)
    await sandbox.wait_ready(timeout=budget)
    assert timeouts and 0 < timeouts[0] <= cap


async def test_wait_ready_poll_keeps_injected_rpc_contract():
    class StrictRPC(FakeControlRPC):
        async def get_session(self, req):
            return await super().get_session(req)

    rpc = StrictRPC()
    rpc.wait_unimplemented = True
    sandbox = await AsyncClient(rpc=rpc).create(workspace_id="ws-1", wait=False)
    await sandbox.wait_ready(timeout=1)
    assert sandbox.state == "RUNNING"


def test_async_client_enables_http2_keepalive():
    from tenki_sandbox._transport import CHANNEL_OPTIONS, KEEPALIVE_CHANNEL_OPTIONS

    client = AsyncClient(base_url="http://localhost:8090", auth_token="tk_test")
    assert client._rpc._channel_options == CHANNEL_OPTIONS
    assert set(KEEPALIVE_CHANNEL_OPTIONS) <= set(CHANNEL_OPTIONS)
    assert dict(KEEPALIVE_CHANNEL_OPTIONS)["grpc.keepalive_time_ms"] == 30_000


@pytest.mark.parametrize("code", ["UNAVAILABLE", "NOT_FOUND"])
async def test_async_wait_resumed_tolerates_transient_poll_failure(monkeypatch, code):
    rpc = FakeControlRPC()
    rpc.get_states = [pb.SESSION_STATE_RESUMING, pb.SESSION_STATE_RUNNING]
    sandbox = await AsyncClient(rpc=rpc).create(workspace_id="ws-1", wait=False)
    calls = _flaky_async_get_session(rpc, FakeRPCError(code, "transient"))
    monkeypatch.setattr("tenki_sandbox.aio.sandbox.asyncio.sleep", _no_sleep)

    await sandbox.wait_resumed(timeout=5)

    assert sandbox.state == "RUNNING"
    assert len(calls) == 3


async def test_async_resume_does_not_retry_ssh_unavailable(monkeypatch):
    from tenki_sandbox.errors import SSHUnavailableError

    rpc = FakeControlRPC()
    sandbox = await AsyncClient(rpc=rpc).create(workspace_id="ws-1", wait=False)
    _script_async_resume(rpc, [FakeRPCError("UNAVAILABLE", "ssh gateway unavailable")])
    sleeps = _fake_async_resume_clock(monkeypatch)
    with pytest.raises(SSHUnavailableError):
        await sandbox.resume()
    assert len(rpc.requests["resume_session"]) == 1
    assert sleeps == []
