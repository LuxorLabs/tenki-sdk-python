"""SSHGatewayClientService goes over the Connect protocol (plain HTTPS POST),
matching the Go SDK; edge ingress does not route raw gRPC for this service."""

from __future__ import annotations

import asyncio
import http.server
import inspect
import json
import socketserver
import threading

import grpc  # noqa: E402
import pytest
from _client_metadata import EXPECTED_CLIENT_METADATA, client_metadata_of
from _fakes import _FakeAio, _FakeStub

from tenki_sandbox._pb import (
    pb,
    ssh_pb,
)
from tenki_sandbox._transport import GrpcConfig, GrpcSandboxRPC
from tenki_sandbox.aio import _transport as aio_transport
from tenki_sandbox.aio._transport import AsyncGrpcSandboxRPC
from tenki_sandbox.aio.data_plane import (
    AsyncDataPlaneCredentialManager,
    AsyncGrpcDataPlaneRPC,
    _credential_error_is_retryable,
)
from tenki_sandbox.errors import (
    PermissionDeniedError,
    UnauthorizedError,
)

SSH_SERVICE = "/tenki.sandbox.v1.SSHGatewayClientService"
SSH_LEGACY_SERVICE = "/tenki.sandbox.v1.SSHGatewayService"


class _Handler(http.server.BaseHTTPRequestHandler):
    seen: list[dict] = []
    # When True, only the legacy combined service path is mounted (pre-#3866 engine).
    legacy_only = False

    def do_POST(self):
        body = self.rfile.read(int(self.headers.get("Content-Length", "0")))
        type(self).seen.append(
            {
                "path": self.path,
                "content_type": self.headers.get("Content-Type"),
                "authorization": self.headers.get("Authorization"),
                "connect_version": self.headers.get("Connect-Protocol-Version"),
                "client_metadata": client_metadata_of(self.headers.items()),
                "body": body,
            }
        )
        if type(self).legacy_only and self.path.startswith(SSH_SERVICE + "/"):
            payload = b"404 page not found"
            self.send_response(404)
            self.send_header("Content-Type", "text/plain")
            self.send_header("Content-Length", str(len(payload)))
            self.end_headers()
            self.wfile.write(payload)
            return
        if self.path in (f"{SSH_SERVICE}/IssueSandboxSSHCert", f"{SSH_LEGACY_SERVICE}/IssueSandboxSSHCert"):
            resp = ssh_pb.IssueSandboxSSHCertResponse(ssh_cert="ssh-ed25519-cert c", ca_pub="ca-pub")
            payload = resp.SerializeToString()
            self.send_response(200)
            self.send_header("Content-Type", "application/proto")
            self.send_header("Content-Length", str(len(payload)))
            self.end_headers()
            self.wfile.write(payload)
            return
        payload = json.dumps({"code": "unauthenticated", "message": "bad token"}).encode()
        self.send_response(401)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(payload)))
        self.end_headers()
        self.wfile.write(payload)

    def log_message(self, *args):
        pass


@pytest.fixture()
def connect_server():
    _Handler.seen = []
    _Handler.legacy_only = False
    with socketserver.TCPServer(("127.0.0.1", 0), _Handler) as srv:
        thread = threading.Thread(target=srv.serve_forever, daemon=True)
        thread.start()
        try:
            yield f"http://127.0.0.1:{srv.server_address[1]}"
        finally:
            srv.shutdown()
            thread.join()


def test_issue_ssh_cert_uses_connect_protocol(connect_server):
    rpc = GrpcSandboxRPC(GrpcConfig(base_url=connect_server, auth_token="tk_test"))
    req = ssh_pb.IssueSandboxSSHCertRequest(session_id="sid-1", public_key="ssh-ed25519 AAAA")
    resp = rpc.issue_ssh_cert(req)
    assert resp.ssh_cert == "ssh-ed25519-cert c"
    assert resp.ca_pub == "ca-pub"

    seen = _Handler.seen[0]
    assert seen["path"] == f"{SSH_SERVICE}/IssueSandboxSSHCert"
    assert seen["content_type"] == "application/proto"
    assert seen["connect_version"] == "1"
    assert seen["authorization"] == "Bearer tk_test"
    assert seen["client_metadata"] == EXPECTED_CLIENT_METADATA
    parsed = ssh_pb.IssueSandboxSSHCertRequest()
    parsed.ParseFromString(seen["body"])
    assert parsed.session_id == "sid-1"


def test_falls_back_to_legacy_service_path(connect_server):
    _Handler.legacy_only = True
    rpc = GrpcSandboxRPC(GrpcConfig(base_url=connect_server, auth_token="tk_test"))
    resp = rpc.issue_ssh_cert(ssh_pb.IssueSandboxSSHCertRequest(session_id="sid-1", public_key="k"))
    assert resp.ssh_cert == "ssh-ed25519-cert c"
    paths = [s["path"] for s in _Handler.seen]
    assert paths == [
        f"{SSH_SERVICE}/IssueSandboxSSHCert",
        f"{SSH_LEGACY_SERVICE}/IssueSandboxSSHCert",
    ]


def test_connect_error_maps_to_sdk_error(connect_server):
    rpc = GrpcSandboxRPC(GrpcConfig(base_url=connect_server, auth_token="tk_test"))
    with pytest.raises(UnauthorizedError, match="bad token"):
        rpc.list_active_ssh_gateways(ssh_pb.ListActiveSSHGatewaysRequest())


# ------------------------------------------------- streaming deadline (sync)


class _TimeoutStub:
    def __init__(self):
        self.calls = []

    def CreateSession(self, request, metadata=None, timeout=None):
        self.calls.append(("CreateSession", timeout))
        return pb.CreateSessionResponse()

    def WaitSession(self, request, metadata=None, timeout=None):
        self.calls.append(("WaitSession", timeout))
        return iter(())


def test_sync_streaming_rpc_does_not_inherit_client_timeout():
    # The client-wide timeout is a unary deadline; long-lived streams must not
    # inherit it or a control-plane tunnel dies with DEADLINE_EXCEEDED.
    rpc = GrpcSandboxRPC(GrpcConfig(base_url="http://localhost:8090", auth_token="tk_test", timeout=30))
    rpc._stub = _TimeoutStub()

    rpc.create_session(pb.CreateSessionRequest())  # unary keeps the deadline
    assert rpc._stub.calls[-1] == ("CreateSession", 30)

    list(rpc.wait_session(pb.WaitSessionRequest()))  # stream: no default deadline
    assert rpc._stub.calls[-1] == ("WaitSession", None)

    list(rpc.wait_session(pb.WaitSessionRequest(), timeout=5))  # explicit honored
    assert rpc._stub.calls[-1] == ("WaitSession", 5)


def _rpc():
    rpc = AsyncGrpcSandboxRPC(GrpcConfig(base_url="http://localhost:8090", auth_token="tk_test"))
    rpc._stub = _FakeStub()  # bypass real grpc.aio channel creation
    return rpc


async def test_async_transport_starts_channel_connection(monkeypatch):
    import grpc

    from tenki_sandbox._internal.proto.tenki.sandbox.v1 import sandbox_pb2_grpc

    class Channel:
        connecting = False
        closed = False

        def get_state(self, try_to_connect=False):
            self.connecting = try_to_connect

        async def close(self, _grace):
            self.closed = True

    channel = Channel()
    monkeypatch.setattr(grpc.aio, "insecure_channel", lambda _target, options=None: channel)
    monkeypatch.setattr(sandbox_pb2_grpc, "SandboxServiceStub", lambda candidate: object())

    rpc = AsyncGrpcSandboxRPC(GrpcConfig(base_url="http://localhost:8090", auth_token="tk_test"))

    assert rpc._channel is channel
    assert channel.connecting is True
    await rpc.close()
    assert channel.closed is True


async def test_unary_method_is_coroutine_and_passes_auth_metadata():
    rpc = _rpc()
    assert inspect.iscoroutinefunction(rpc.create_session)
    resp = await rpc.create_session(pb.CreateSessionRequest())
    assert isinstance(resp, pb.CreateSessionResponse)
    name, metadata, timeout = rpc._stub.calls[-1]
    assert ("authorization", "Bearer tk_test") in metadata


def test_streaming_method_returns_async_iterator_not_coroutine():
    rpc = _rpc()
    assert not inspect.iscoroutinefunction(rpc.wait_session)
    call = rpc.wait_session(pb.WaitSessionRequest())
    assert hasattr(call, "__aiter__")


async def test_streaming_method_iterates():
    rpc = _rpc()
    items = [item async for item in rpc.wait_session(pb.WaitSessionRequest())]
    assert len(items) == 1 and isinstance(items[0], pb.WaitSessionResponse)


async def test_streaming_rpc_does_not_inherit_client_timeout():
    # A client-wide timeout is a unary deadline; long-lived streams must not get
    # it or a persistent tunnel dies with DEADLINE_EXCEEDED after `timeout`.
    rpc = AsyncGrpcSandboxRPC(GrpcConfig(base_url="http://localhost:8090", auth_token="tk_test", timeout=30))
    rpc._stub = _FakeStub()

    await rpc.create_session(pb.CreateSessionRequest())  # unary keeps the deadline
    assert rpc._stub.calls[-1][2] == 30

    rpc.wait_session(pb.WaitSessionRequest())  # stream: no default deadline
    assert rpc._stub.calls[-1][2] is None

    rpc.wait_session(pb.WaitSessionRequest(), timeout=5)  # explicit still honored
    assert rpc._stub.calls[-1][2] == 5


async def test_ssh_method_uses_connect_shim_via_executor(monkeypatch):
    seen = {}

    def fake_connect(http_base, metadata, service, rpc_name, request, *, timeout=None):
        seen["service"] = service
        seen["rpc_name"] = rpc_name
        seen["http_base"] = http_base
        return ssh_pb.IssueSandboxSSHCertResponse(ssh_cert="CERT")

    monkeypatch.setattr(aio_transport, "connect_unary_blocking", fake_connect)
    rpc = _rpc()
    assert inspect.iscoroutinefunction(rpc.issue_ssh_cert)
    resp = await rpc.issue_ssh_cert(ssh_pb.IssueSandboxSSHCertRequest())
    assert resp.ssh_cert == "CERT"
    assert seen["rpc_name"] == "IssueSandboxSSHCert"
    assert seen["service"] == AsyncGrpcSandboxRPC._SSH_SERVICE
    assert seen["http_base"] == "http://localhost:8090"


# --------------------------------------------------- credential renewal retries


def test_credential_error_retryable_classification():
    # FAILED_PRECONDITION (still provisioning) and non-gRPC transients retry;
    # permanent gRPC statuses do not.
    assert _credential_error_is_retryable(_FakeAio(grpc.StatusCode.FAILED_PRECONDITION)) is True
    assert (
        _credential_error_is_retryable(
            _FakeAio(
                grpc.StatusCode.FAILED_PRECONDITION,
                "session not RUNNING (state=CREATING)",
            )
        )
        is True
    )
    assert (
        _credential_error_is_retryable(
            _FakeAio(
                grpc.StatusCode.FAILED_PRECONDITION,
                "session not RUNNING (state=RESUMING)",
            )
        )
        is True
    )
    assert (
        _credential_error_is_retryable(
            _FakeAio(
                grpc.StatusCode.FAILED_PRECONDITION,
                "session not RUNNING (state=PAUSED)",
            )
        )
        is False
    )
    assert _credential_error_is_retryable(_FakeAio(grpc.StatusCode.PERMISSION_DENIED)) is False
    assert _credential_error_is_retryable(_FakeAio(grpc.StatusCode.UNAUTHENTICATED)) is False
    assert _credential_error_is_retryable(ValueError("non-grpc")) is True
    mapped = PermissionDeniedError("revoked")
    mapped.__cause__ = _FakeAio(grpc.StatusCode.PERMISSION_DENIED)
    assert _credential_error_is_retryable(mapped) is False


async def test_async_data_plane_channels_are_shared_by_origin(monkeypatch):
    from tenki_sandbox._internal.proto.tenki.sandbox.v1 import sandbox_pb2_grpc

    class Channel:
        closed = False

        async def close(self, _grace):
            self.closed = True

    class Credentials:
        def current(self):
            return "credential"

    created = []

    def new_channel(target, options=None):
        assert dict(options or ())["grpc.keepalive_time_ms"] == 30_000
        channel = Channel()
        created.append((target, channel))
        return channel

    monkeypatch.setattr(grpc.aio, "insecure_channel", new_channel)
    monkeypatch.setattr(
        sandbox_pb2_grpc,
        "SandboxSessionDataPlaneServiceStub",
        lambda channel: object(),
    )

    first = AsyncGrpcDataPlaneRPC("http://shared-async.test:8080/a", Credentials())
    second = AsyncGrpcDataPlaneRPC("http://shared-async.test:8080/b", Credentials())
    first._ensure_stub()
    second._ensure_stub()

    assert first._channel is second._channel
    assert len(created) == 1
    await first.close()
    assert created[0][1].closed is False
    await second.close()
    assert created[0][1].closed is True


async def test_credential_renew_stops_on_permanent_error():
    calls = {"n": 0}

    class FakeRpc:
        async def create_session_credential(self, req):
            calls["n"] += 1
            raise PermissionDeniedError("revoked") from _FakeAio(grpc.StatusCode.PERMISSION_DENIED)

    class FakeClient:
        _rpc = FakeRpc()

    class FakeSandbox:
        id = "sess-1"
        _client = FakeClient()

        async def _renew_data_plane(self):
            # The manager renews through the sandbox so a relocated session
            # rebinds its transport; mirror that seam here.
            await self._client._rpc.create_session_credential(None)
            return ""

    mgr = AsyncDataPlaneCredentialManager(FakeSandbox())
    with pytest.raises(PermissionDeniedError):
        await mgr._renew_loop(0)  # permanent error -> raise, do not loop
    assert calls["n"] == 1  # tried once, did not hammer


async def test_credential_renew_records_permanent_error_via_done_callback():
    # The renewal task is detached; a permanent-error raise must be retrieved and
    # recorded by _on_renew_done, not left as a dangling task exception.
    calls = {"n": 0}

    class FakeRpc:
        async def create_session_credential(self, req):
            calls["n"] += 1
            raise PermissionDeniedError("revoked") from _FakeAio(grpc.StatusCode.PERMISSION_DENIED)

    class FakeClient:
        _rpc = FakeRpc()

    class FakeSandbox:
        id = "sess-1"
        _client = FakeClient()

        async def _renew_data_plane(self):
            # The manager renews through the sandbox so a relocated session
            # rebinds its transport; mirror that seam here.
            await self._client._rpc.create_session_credential(None)
            return ""

    mgr = AsyncDataPlaneCredentialManager(FakeSandbox())
    loop = asyncio.get_running_loop()
    task = loop.create_task(mgr._renew_loop(0))
    task.add_done_callback(mgr._on_renew_done)  # same wiring as _schedule
    await asyncio.sleep(0.05)  # let the detached task run + callback fire

    assert calls["n"] == 1
    assert isinstance(mgr._renew_error, PermissionDeniedError)  # recorded
    assert task.done() and not task.cancelled()
    assert isinstance(task.exception(), PermissionDeniedError)  # retrievable, not dangling


def test_schedule_skips_without_running_loop_but_keeps_expiry():
    # No running loop at set() (sync construction): renewal isn't scheduled, but
    # the expiry is retained so it can be recovered later.
    from datetime import datetime, timedelta, timezone

    cred = pb.SessionCredential(credential="c")
    cred.expires_at.FromDatetime(datetime.now(timezone.utc) + timedelta(seconds=100))

    class FakeSandbox:
        id = "sess-1"
        _client = None

    mgr = AsyncDataPlaneCredentialManager(FakeSandbox(), cred)
    assert mgr._task is None
    assert mgr._expires_at is not None


async def test_ensure_scheduled_recovers_renewal_in_loop():
    from datetime import datetime, timedelta, timezone

    cred = pb.SessionCredential(credential="c")
    cred.expires_at.FromDatetime(datetime.now(timezone.utc) + timedelta(seconds=100))

    class FakeSandbox:
        id = "sess-1"
        _client = None

    mgr = AsyncDataPlaneCredentialManager(FakeSandbox(), cred)
    # simulate the sync-construction state (no task scheduled)
    if mgr._task is not None:
        mgr._task.cancel()
    mgr._task = None

    mgr.ensure_scheduled()
    assert mgr._task is not None  # recovered
    mgr.stop()
