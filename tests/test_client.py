from __future__ import annotations

import asyncio
import dataclasses
import threading
import time

import pytest
from _client_metadata import EXPECTED_CLIENT_METADATA
from _fakes import FakeClientRPCError as FakeRPCError
from _fakes import (
    FakeCiRunnerSizesRPC,
    FakeControlRPC,
    FakeListIncludeTerminatedRPC,
    FakeRuntimeError,
    FakeWhoAmIRPC,
)
from _fakes import FakeClientRPC as FakeRPC
from _fakes import FakeClock
from _fakes import FakeRPCError as AsyncRPCError

import tenki_sandbox
from tenki_sandbox import sandbox as sandbox_module
from tenki_sandbox import (
    AsyncClient,
    AsyncSandbox,
    CIRunnerSize,
    CIRunnerSizes,
    Client,
    Identity,
    IdentityWorkspace,
    InvalidAuthTokenError,
    MissingAuthTokenError,
    PaginationStalledError,
    SandboxError,
    TemplateRuntimeFailedError,
    UnauthorizedError,
    UnavailableError,
    VolumeDetachWaitTimeoutError,
)
from tenki_sandbox._pagination import advance_page_token
from tenki_sandbox._pb import pb, template_pb
from tenki_sandbox._transport import (
    GrpcConfig,
    GrpcSandboxRPC,
    auth_metadata,
    grpc_target,
    resolve_gateway_url,
)
from tenki_sandbox.aio.data_plane import _AsyncDataPlaneEndpointHints
from tenki_sandbox.constants import SDK_VERSION
from tenki_sandbox.data_plane import _DataPlaneEndpointHints
from tenki_sandbox.models import VolumeMount


def test_client_requires_auth_without_injected_rpc(sdk, monkeypatch):
    monkeypatch.delenv("TENKI_AUTH_TOKEN", raising=False)
    monkeypatch.delenv("TENKI_API_KEY", raising=False)
    monkeypatch.delenv("LUXOR_AUTH_TOKEN", raising=False)
    monkeypatch.delenv("LUXOR_API_KEY", raising=False)

    with pytest.raises(MissingAuthTokenError):
        sdk.client()


def test_data_plane_endpoint_hint_resolution_is_singleflight():
    hints = _DataPlaneEndpointHints()
    calls = 0
    calls_lock = threading.Lock()

    def resolve():
        nonlocal calls
        with calls_lock:
            calls += 1
        time.sleep(0.02)
        return "https://node.test"

    results = []
    threads = [threading.Thread(target=lambda: results.append(hints.resolve(resolve))) for _ in range(8)]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join()

    assert calls == 1
    assert results == ["https://node.test"] * 8


def test_data_plane_endpoint_hint_waiters_retry_resolver_failure():
    hints = _DataPlaneEndpointHints()
    calls = 0
    calls_lock = threading.Lock()

    def resolve():
        nonlocal calls
        with calls_lock:
            calls += 1
            call = calls
        time.sleep(0.02)
        if call == 1:
            raise RuntimeError("transient resolver failure")
        return "https://node.test"

    results = []

    def run():
        try:
            results.append(hints.resolve(resolve))
        except Exception as err:
            results.append(err)

    threads = [threading.Thread(target=run) for _ in range(8)]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join()

    assert calls == 2
    assert sum(isinstance(result, RuntimeError) for result in results) == 1
    assert results.count("https://node.test") == 7


def test_data_plane_endpoint_hints_are_isolated_per_session():
    first = _DataPlaneEndpointHints()
    second = _DataPlaneEndpointHints()
    first.remember("https://first.test")
    second.remember("https://second.test")

    assert first.current() == "https://first.test"
    assert second.current() == "https://second.test"

    first.clear()
    assert first.current() == ""


def test_client_sandboxes_isolate_data_plane_endpoint_hints():
    client = Client(rpc=FakeRPC())
    first = client.create(wait=False)
    second = client.create(wait=False)

    first._data_plane_endpoint_hints.remember("https://node.test")

    assert second._data_plane_endpoint_hints.current() == ""


def test_renew_data_plane_rejects_failed_route_endpoint():
    rpc = FakeRPC()
    rpc.create_session_credential = lambda _req: pb.CreateSessionCredentialResponse(
        data_plane_endpoint="https://dead.test",
        route_status=pb.DATA_PLANE_ROUTE_STATUS_FAILED,
    )
    sandbox = Client(rpc=rpc).create(wait=False)

    assert sandbox._renew_data_plane() == ""
    assert sandbox._data_plane_rpc is None


def test_refresh_hinted_data_plane_keeps_hint_after_failed_renewal():
    rpc = FakeRPC()
    rpc.create_session_credential = lambda _req: pb.CreateSessionCredentialResponse(
        data_plane_endpoint="https://dead.test",
        route_status=pb.DATA_PLANE_ROUTE_STATUS_FAILED,
    )
    sandbox = Client(rpc=rpc).create(wait=False)
    data_plane = object()
    sandbox._data_plane_rpc = data_plane
    sandbox._data_plane_from_hint = True

    sandbox._refresh_hinted_data_plane(data_plane)

    assert sandbox._data_plane_from_hint is True


def test_ensure_data_plane_discards_rpc_after_serving_failure():
    class FailingDataPlaneRPC:
        closed = False

        def ensure_serving(self, _session_id):
            raise FakeRPCError("UNAVAILABLE")

        def close(self):
            self.closed = True

    class CredentialManager:
        stopped = False

        def current_for(self, _endpoint):
            return "", True

        def expired(self):
            return False

        def stop(self):
            self.stopped = True

    sandbox = Client(rpc=FakeRPC()).create(wait=False)
    data_plane = FailingDataPlaneRPC()
    credentials = CredentialManager()
    sandbox._data_plane_rpc = data_plane
    sandbox._data_plane_credentials = credentials

    with pytest.raises(SandboxError):
        sandbox._ensure_data_plane()

    assert data_plane.closed is True
    assert credentials.stopped is True
    assert sandbox._data_plane_rpc is None


@pytest.mark.parametrize("auth_token", ["ory_st_test", "cookie:session-token"])
@pytest.mark.parametrize("rpc", [None, object()])
def test_client_rejects_invalid_auth_tokens(sdk, auth_token, rpc):
    with pytest.raises(InvalidAuthTokenError):
        sdk.client(auth_token=auth_token, rpc=rpc)


def test_invalid_auth_token_is_unauthorized_error():
    assert issubclass(InvalidAuthTokenError, UnauthorizedError)


@pytest.mark.parametrize("rpc", [None, object()])
def test_client_accepts_api_key_as_an_alias_for_auth_token(sdk, rpc, monkeypatch):
    monkeypatch.delenv("TENKI_AUTH_TOKEN", raising=False)
    monkeypatch.delenv("TENKI_API_KEY", raising=False)
    monkeypatch.delenv("LUXOR_AUTH_TOKEN", raising=False)
    monkeypatch.delenv("LUXOR_API_KEY", raising=False)

    assert sdk.client(api_key="tk_alias", rpc=rpc).auth_token == "tk_alias"
    assert sdk.client(auth_token="tk_same", api_key="tk_same", rpc=rpc).auth_token == "tk_same"


def test_auth_token_wins_over_the_api_key_alias(sdk):
    assert sdk.client(auth_token="tk_one", api_key="tk_two", rpc=object()).auth_token == "tk_one"


def test_api_key_alias_is_validated_like_auth_token(monkeypatch):
    monkeypatch.delenv("TENKI_AUTH_TOKEN", raising=False)
    monkeypatch.delenv("TENKI_API_KEY", raising=False)
    monkeypatch.delenv("LUXOR_AUTH_TOKEN", raising=False)
    monkeypatch.delenv("LUXOR_API_KEY", raising=False)

    with pytest.raises(InvalidAuthTokenError):
        Client(api_key="ory_st_test", rpc=object())


def test_api_key_alias_takes_precedence_over_the_environment(monkeypatch):
    monkeypatch.setenv("TENKI_AUTH_TOKEN", "tk_env")

    assert Client(api_key="tk_explicit", rpc=object()).auth_token == "tk_explicit"


@pytest.mark.parametrize("blank", ["", "   ", "\t\n"])
def test_blank_credentials_count_as_absent(blank, monkeypatch):
    """Whitespace-only values must behave like "" - no spurious conflict, env still wins."""
    monkeypatch.delenv("TENKI_API_KEY", raising=False)
    monkeypatch.delenv("LUXOR_AUTH_TOKEN", raising=False)
    monkeypatch.delenv("LUXOR_API_KEY", raising=False)
    monkeypatch.setenv("TENKI_AUTH_TOKEN", "tk_env")

    assert Client(auth_token="tk_real", api_key=blank, rpc=object()).auth_token == "tk_real"
    assert Client(auth_token=blank, api_key="tk_real", rpc=object()).auth_token == "tk_real"
    assert Client(auth_token=blank, rpc=object()).auth_token == "tk_env"
    assert Client(api_key=blank, rpc=object()).auth_token == "tk_env"


def test_padded_credentials_are_trimmed_not_conflicting(rpc=None):
    assert Client(auth_token=" tk_same ", api_key="tk_same", rpc=object()).auth_token == "tk_same"


def test_auth_metadata_and_grpc_target_are_provider_friendly():
    assert auth_metadata(" tk_test ") == (
        ("authorization", "Bearer tk_test"),
        *EXPECTED_CLIENT_METADATA.items(),
    )
    assert grpc_target("https://api.tenki.cloud") == ("api.tenki.cloud:443", True)
    assert grpc_target("http://localhost:8090") == ("localhost:8090", False)
    assert grpc_target("localhost:8090") == ("localhost:8090", True)


def test_sync_transport_closes_without_a_background_connectivity_monitor(monkeypatch):
    import grpc

    from tenki_sandbox._internal.proto.tenki.sandbox.v1 import sandbox_pb2_grpc

    class Channel:
        closed = False

        def close(self):
            self.closed = True

    channel = Channel()

    def unexpected_monitor(_channel):
        raise AssertionError("unused connectivity monitors race with channel.close()")

    channel_options = []

    def new_channel(_target, options=None):
        channel_options.append(dict(options or ()))
        return channel

    monkeypatch.setattr(grpc, "insecure_channel", new_channel)
    monkeypatch.setattr(grpc, "channel_ready_future", unexpected_monitor)
    monkeypatch.setattr(sandbox_pb2_grpc, "SandboxServiceStub", lambda candidate: object())

    rpc = GrpcSandboxRPC(GrpcConfig(base_url="http://localhost:8090", auth_token="tk_test"))

    assert rpc._channel is channel
    rpc.close()
    assert channel.closed is True


def test_gateway_url_derivation_preserves_port_and_overrides():
    assert resolve_gateway_url(None, "https://api.tenki.cloud") == "wss://sandbox-gateway.tenki.cloud"
    assert resolve_gateway_url(None, "https://api.tenki.lab:4443") == "wss://sandbox-gateway.tenki.lab:4443"
    assert resolve_gateway_url(None, "http://localhost:8090") == "ws://sandbox-gateway.localhost:8090"
    assert resolve_gateway_url(None, "localhost:8090") == "wss://sandbox-gateway.localhost:8090"
    assert resolve_gateway_url("ws://gateway.example", "http://localhost:8090") == "ws://gateway.example"


def test_public_error_exports_are_importable():
    for name in [
        "VolumeNotFoundError",
        "VolumeInUseError",
        "VolumeSyncPendingError",
        "SnapshotNotFoundError",
        "TemplateNotFoundError",
        "TemplateExistsError",
        "TemplateBuildFailedError",
        "TemplateBuildInProgressError",
        "TemplateRuntimeFailedError",
        "WaitReadyFailedError",
        "PauseFailedError",
        "PauseWaitCancelledError",
        "InvalidStateError",
        "InvalidArgumentError",
        "UnavailableError",
        "InvalidAuthTokenError",
        "StreamClosedError",
        "CapabilityUnavailableError",
        "PrimitiveTimeoutError",
    ]:
        assert getattr(tenki_sandbox, name)


def test_template_runtime_failure_preserves_running_sandbox():
    from google.protobuf.any_pb2 import Any

    from tenki_sandbox.errors import _grpc_status_message_class, map_rpc_error

    failure = pb.TemplateRuntimeFailure(
        session=pb.SandboxSession(
            id="session-1",
            state=pb.SESSION_STATE_RUNNING,
            runtime_state=template_pb.TEMPLATE_RUNTIME_STATE_FAILED,
        ),
        reason="runtime readiness deadline exceeded",
    )
    packed = Any()
    packed.Pack(failure)
    status = _grpc_status_message_class()(
        code=9,
        message="template runtime failed",
        details=[packed],
    )
    err = FakeRuntimeError(status.SerializeToString())

    mapped = map_rpc_error(err)
    assert isinstance(mapped, TemplateRuntimeFailedError)
    assert mapped.reason == "runtime readiness deadline exceeded"
    assert mapped.sandbox.id == "session-1"
    assert mapped.sandbox.state == "RUNNING"
    assert mapped.sandbox.runtime_state == "FAILED"


@pytest.mark.asyncio
async def test_runtime_failure_cleans_up_missing_public_egress():
    from types import SimpleNamespace

    from google.protobuf.any_pb2 import Any

    from tenki_sandbox.aio.client import AsyncClient
    from tenki_sandbox.errors import _grpc_status_message_class

    packed = Any()
    packed.Pack(
        pb.TemplateRuntimeFailure(session=pb.SandboxSession(id="session-1", state=pb.SESSION_STATE_RUNNING))
    )
    status = _grpc_status_message_class()(code=9, message="template runtime failed", details=[packed])
    terminated = []

    def fail(_request):
        raise FakeRuntimeError(status.SerializeToString())

    def terminate(request):
        terminated.append(request.session_id)

    def sync_rpc():
        return SimpleNamespace(create_session_with_public_egress=fail, terminate_session=terminate)

    async def async_fail(request):
        fail(request)

    async def async_terminate(request):
        terminate(request)

    with pytest.raises(RuntimeError, match="does not support public egress"):
        Client(rpc=sync_rpc()).create(public_egress={"tcp_ports": [443]}, wait=False)
    with pytest.raises(RuntimeError, match="does not support public egress"):
        await AsyncClient(
            rpc=SimpleNamespace(
                create_session_with_public_egress=async_fail, terminate_session=async_terminate
            )
        ).create(public_egress={"tcp_ports": [443]}, wait=False)
    assert terminated == ["session-1", "session-1"]


def test_volume_attach_detach_updates_frozen_info():
    rpc = FakeRPC()
    sandbox = Client(rpc=rpc).create(workspace_id="ws-1", wait=False)

    sandbox.attach_volume("vol-1", "/workspace/cache", read_only=True)
    assert sandbox.info.volume_mounts == (
        VolumeMount(volume_id="vol-1", mount_path="/workspace/cache", read_only=True),
    )

    sandbox.detach_volume("vol-1", wait=0)
    assert sandbox.info.volume_mounts == ()
    assert rpc.requests["attach_volume"][-1].volume.volume_id == "vol-1"
    assert rpc.requests["detach_volume"][-1].volume_id == "vol-1"


def test_volume_detach_waits_past_historical_detached_attachment():
    rpc = FakeRPC()
    sandbox = Client(rpc=rpc).create(workspace_id="ws-1", wait=False)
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
def test_volume_detach_wait(
    monkeypatch, wait, detached_on_refresh, want_refreshes, want_sleeps, want_states, times_out
):
    sandbox = Client(rpc=FakeRPC()).create(workspace_id="ws-1", wait=False)
    clock = FakeClock()
    refreshes = []

    def set_state(state):
        mounts = (VolumeMount(volume_id="vol-1", mount_path="/data", state=state),)
        sandbox._info = dataclasses.replace(sandbox.info, volume_mounts=mounts)

    def refresh():
        refreshes.append(clock.now)
        set_state("DETACHED" if len(refreshes) == detached_on_refresh else "SYNC_PENDING")

    set_state("ATTACHED")
    monkeypatch.setattr(sandbox, "refresh", refresh)
    monkeypatch.setattr(sandbox_module, "time", clock)
    if times_out:
        with pytest.raises(VolumeDetachWaitTimeoutError, match="timeout waiting for volume vol-1 to detach") as raised:
            sandbox.detach_volume("vol-1", wait=wait)
        assert isinstance(raised.value, TimeoutError)
    else:
        sandbox.detach_volume("vol-1", wait=wait)
    assert [mount.state for mount in sandbox.info.volume_mounts] == want_states
    assert len(refreshes) == want_refreshes
    assert clock.sleeps == pytest.approx(want_sleeps)


def test_client_enables_http2_keepalive(monkeypatch):
    import grpc

    channel_options = []

    def new_channel(_target, options=None):
        from unittest.mock import MagicMock

        channel_options.append(dict(options or ()))
        return MagicMock()

    monkeypatch.setattr(grpc, "insecure_channel", new_channel)
    Client(base_url="http://localhost:8090", auth_token="tk_test")
    assert channel_options[0] == {
        "grpc.keepalive_time_ms": 30_000,
        "grpc.keepalive_timeout_ms": 5_000,
        "grpc.http2.ping_timeout_ms": 5_000,
        "grpc.http2.max_pings_without_data": 0,
        "grpc.primary_user_agent": f"luxor-sandbox-python/{SDK_VERSION}",
        "grpc.max_receive_message_length": 33 << 20,
    }


def test_advance_page_token_normalizes_and_rejects_repeated_tokens():
    assert advance_page_token("", " next ") == "next"
    with pytest.raises(PaginationStalledError, match="pagination token did not advance"):
        advance_page_token("next", " next ")


def test_list_ci_runner_sizes_uses_the_keys_workspace_and_maps_each_size():
    rpc = FakeCiRunnerSizesRPC()

    sizes = Client(rpc=rpc).list_ci_runner_sizes()

    assert not rpc.request.HasField("workspace_id")
    assert sizes == CIRunnerSizes(
        sizes=(
            CIRunnerSize(runs_on_label="tenki-small-2c-4g", cpu=2, memory_gib=4, usd_per_minute="0.004"),
            CIRunnerSize(runs_on_label="tenki-medium-4c-8g", cpu=4, memory_gib=8),
        ),
        default_runs_on_label="tenki-small-2c-4g",
    )


def test_include_terminated_defaults_to_false():
    rpc = FakeListIncludeTerminatedRPC()
    Client(rpc=rpc).list()
    assert rpc.list_req.include_terminated is False


def test_include_terminated_forwarded():
    rpc = FakeListIncludeTerminatedRPC()
    Client(rpc=rpc).list(include_terminated=True)
    assert rpc.list_req.include_terminated is True


class AsyncFakeRPC:
    def __init__(self):
        self.list_req = None

    async def list_workspace_sandboxes(self, req):
        self.list_req = req
        return pb.ListWorkspaceSandboxesResponse(sessions=[])


def test_async_include_terminated_forwarded():
    async def run():
        rpc = AsyncFakeRPC()
        await AsyncClient(rpc=rpc).list(include_terminated=True)
        assert rpc.list_req.include_terminated is True

        rpc2 = AsyncFakeRPC()
        await AsyncClient(rpc=rpc2).list()
        assert rpc2.list_req.include_terminated is False

    asyncio.run(run())


def _proto_workspace(workspace_id="ws-1", name="acme"):
    return pb.WhoAmIWorkspace(workspace_id=workspace_id, name=name)


def _simple_resp(owner_type="USER", owner_id="user-1") -> pb.WhoAmIResponse:
    return pb.WhoAmIResponse(owner_type=owner_type, owner_id=owner_id)


def test_who_am_i_calls_rpc():
    rpc = FakeWhoAmIRPC(_simple_resp())
    Client(rpc=rpc).who_am_i()
    assert rpc.called


def test_who_am_i_returns_identity():
    rpc = FakeWhoAmIRPC(_simple_resp())
    result = Client(rpc=rpc).who_am_i()
    assert isinstance(result, Identity)


def test_who_am_i_owner_fields():
    rpc = FakeWhoAmIRPC(_simple_resp(owner_type="WORKSPACE", owner_id="ws-42"))
    ident = Client(rpc=rpc).who_am_i()
    assert ident.owner_type == "WORKSPACE"
    assert ident.owner_id == "ws-42"


def test_who_am_i_empty_workspaces():
    rpc = FakeWhoAmIRPC(_simple_resp())
    ident = Client(rpc=rpc).who_am_i()
    assert ident.workspaces == ()


def test_who_am_i_workspaces():
    resp = pb.WhoAmIResponse(owner_type="USER", owner_id="user-1")
    resp.workspaces.append(_proto_workspace(workspace_id="ws-1", name="acme"))
    resp.workspaces.append(_proto_workspace(workspace_id="ws-2", name="beta"))
    ident = Client(rpc=FakeWhoAmIRPC(resp)).who_am_i()
    assert len(ident.workspaces) == 2
    assert isinstance(ident.workspaces[0], IdentityWorkspace)
    assert ident.workspaces[0].id == "ws-1"
    assert ident.workspaces[0].name == "acme"
    assert ident.workspaces[1].id == "ws-2"


def test_identity_is_frozen():
    rpc = FakeWhoAmIRPC(_simple_resp())
    ident = Client(rpc=rpc).who_am_i()
    with pytest.raises(AttributeError):
        ident.owner_type = "WORKSPACE"  # type: ignore[misc]


async def test_async_data_plane_endpoint_hint_resolution_is_singleflight():
    hints = _AsyncDataPlaneEndpointHints()
    calls = 0

    async def resolve():
        nonlocal calls
        calls += 1
        await asyncio.sleep(0.02)
        return "https://node.test"

    results = await asyncio.gather(*(hints.resolve(resolve) for _ in range(8)))

    assert calls == 1
    assert results == ["https://node.test"] * 8


async def test_async_data_plane_endpoint_hints_are_isolated_per_session():
    first = _AsyncDataPlaneEndpointHints()
    second = _AsyncDataPlaneEndpointHints()
    first.remember("https://first.test")
    second.remember("https://second.test")

    assert first.current() == "https://first.test"
    assert second.current() == "https://second.test"

    first.clear()
    assert first.current() == ""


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
            raise AsyncRPCError("UNAVAILABLE")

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

    with pytest.raises(UnavailableError):
        await sandbox._verify_serving()

    assert data_plane.closed is True
    assert sandbox._data_plane_rpc is None
    assert credentials.stopped is True
    assert sandbox._data_plane_credentials is None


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


async def test_async_who_am_i():
    rpc = FakeControlRPC()
    client = AsyncClient(rpc=rpc)
    ident = await client.who_am_i()
    assert ident.owner_id == "user-1"


async def test_async_list_ci_runner_sizes():
    sizes = await AsyncClient(rpc=FakeControlRPC()).list_ci_runner_sizes()
    assert sizes.default_runs_on_label == "tenki-small-2c-4g"
    assert sizes.sizes[0].memory_gib == 4
    assert sizes.sizes[0].usd_per_minute == "0.004"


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


def test_async_client_enables_http2_keepalive():
    from tenki_sandbox._transport import CHANNEL_OPTIONS, KEEPALIVE_CHANNEL_OPTIONS

    client = AsyncClient(base_url="http://localhost:8090", auth_token="tk_test")
    assert client._rpc._channel_options == CHANNEL_OPTIONS
    assert set(KEEPALIVE_CHANNEL_OPTIONS) <= set(CHANNEL_OPTIONS)
    assert dict(KEEPALIVE_CHANNEL_OPTIONS)["grpc.keepalive_time_ms"] == 30_000


def test_sync_and_async_create_document_tags_limits():
    for method in (Client.create, AsyncClient.create):
        doc = method.__doc__ or ""
        assert "``tags`` holds at most 20 tags." in doc
        assert "at most 32 characters" in doc
