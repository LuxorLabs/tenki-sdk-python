from __future__ import annotations

import asyncio
from unittest.mock import MagicMock, patch

import pytest
from _fakes import FakeAsyncWebSocket as _FakeWS
from _fakes import (
    FakeGateway,
    FakeListResp,
    FakeSSHDiscoveryRPC,
    FakeWS,
    _FakeSSHDiscoveryRPC,
)
from _fakes import FakeSSHSessionRPC as FakeRPC

import tenki_sandbox
from tenki_sandbox import (
    Client,
    SSHCert,
    SSHConn,
    SSHUnavailableError,
)
from tenki_sandbox._pb import pb, ssh_pb
from tenki_sandbox.aio.dial import AsyncDialConn, open_dial_conn
from tenki_sandbox.aio.ssh import AsyncSSHConn, open_ssh_conn
from tenki_sandbox.aio.ssh import _discover_ssh_gateway as _discover_async_ssh_gateway
from tenki_sandbox.aio.tunnel import (
    open_host_port_tunnel,
    open_resilient_host_port_tunnel,
)
from tenki_sandbox.errors import (
    InvalidStateError,
    PermissionDeniedError,
    SessionNotFoundError,
    UnauthorizedError,
)
from tenki_sandbox.ssh import (
    _build_gateway_ssh_url,
    _discover_ssh_gateway,
    _override_gateway_host,
    _raise_ws_connect_error,
)

# ---------------------------------------------------------------------------
# _build_gateway_ssh_url
# ---------------------------------------------------------------------------


class TestBuildGatewaySshUrl:
    def test_http_becomes_ws(self):
        url = _build_gateway_ssh_url("http://gateway.example", "sid-1")
        assert url == "ws://gateway.example/v1/ssh/sid-1"

    def test_https_becomes_wss(self):
        url = _build_gateway_ssh_url("https://gateway.example", "sid-1")
        assert url == "wss://gateway.example/v1/ssh/sid-1"

    def test_ws_stays_ws(self):
        url = _build_gateway_ssh_url("ws://gateway.example", "sid-1")
        assert url == "ws://gateway.example/v1/ssh/sid-1"

    def test_wss_stays_wss(self):
        url = _build_gateway_ssh_url("wss://gateway.example:8443", "sid-1")
        assert url == "wss://gateway.example:8443/v1/ssh/sid-1"

    def test_empty_input_returns_empty(self):
        assert _build_gateway_ssh_url("", "sid-1") == ""

    def test_no_scheme_defaults_to_wss(self):
        url = _build_gateway_ssh_url("gateway.example", "sid-1")
        assert url == "wss://gateway.example/v1/ssh/sid-1"

    def test_trailing_slash_stripped(self):
        url = _build_gateway_ssh_url("wss://gateway.example/", "sid-1")
        assert url == "wss://gateway.example/v1/ssh/sid-1"


# ---------------------------------------------------------------------------
# _override_gateway_host
# ---------------------------------------------------------------------------


class TestOverrideGatewayHost:
    def test_replaces_scheme_and_host(self):
        base = "wss://old-gw.example/v1/ssh/sid-1"
        result = _override_gateway_host(base, "wss://new-gw.example", "sid-1")
        assert result == "wss://new-gw.example/v1/ssh/sid-1"

    def test_preserves_path_from_base(self):
        base = "wss://old-gw.example/v1/ssh/session-42"
        result = _override_gateway_host(base, "wss://new-gw.example:9090", "session-42")
        assert result == "wss://new-gw.example:9090/v1/ssh/session-42"

    def test_empty_base_builds_fresh_url(self):
        result = _override_gateway_host("", "wss://new-gw.example", "sid-1")
        assert result == "wss://new-gw.example/v1/ssh/sid-1"

    def test_http_override_becomes_ws(self):
        base = "wss://old-gw.example/v1/ssh/sid-1"
        result = _override_gateway_host(base, "http://new-gw.example", "sid-1")
        assert result == "ws://new-gw.example/v1/ssh/sid-1"

    def test_no_scheme_override_defaults_to_wss(self):
        base = "wss://old-gw.example/v1/ssh/sid-1"
        result = _override_gateway_host(base, "new-gw.example", "sid-1")
        assert result == "wss://new-gw.example/v1/ssh/sid-1"


# ---------------------------------------------------------------------------
# _discover_ssh_gateway
# ---------------------------------------------------------------------------


class TestDiscoverSshGateway:
    @pytest.mark.parametrize("session_id", ["", "   "])
    def test_empty_session_skips_discovery(self, session_id):
        rpc = FakeSSHDiscoveryRPC(resp=FakeListResp([]))
        assert _discover_ssh_gateway(rpc, session_id) == ""
        assert rpc.calls == []

    def test_healthy_gateway_with_bridge_returns_url(self):
        gw = FakeGateway(healthy=True, ws_bridge_endpoint="wss://bridge.example")
        rpc = FakeSSHDiscoveryRPC(resp=FakeListResp([gw]))
        url = _discover_ssh_gateway(rpc, "sid-1")
        assert url == "wss://bridge.example/v1/ssh/sid-1"
        assert rpc.calls[0].session_id == "sid-1"

    def test_unhealthy_gateway_skipped(self):
        gw = FakeGateway(healthy=False, ws_bridge_endpoint="wss://bridge.example")
        rpc = FakeSSHDiscoveryRPC(resp=FakeListResp([gw]))
        assert _discover_ssh_gateway(rpc, "sid-1") == ""

    def test_empty_bridge_skipped(self):
        gw = FakeGateway(healthy=True, ws_bridge_endpoint="")
        rpc = FakeSSHDiscoveryRPC(resp=FakeListResp([gw]))
        assert _discover_ssh_gateway(rpc, "sid-1") == ""

    def test_rpc_error_returns_empty(self):
        rpc = FakeSSHDiscoveryRPC(raises=RuntimeError("network error"))
        assert _discover_ssh_gateway(rpc, "sid-1") == ""

    def test_first_healthy_wins(self):
        gw1 = FakeGateway(healthy=False, ws_bridge_endpoint="wss://bad.example")
        gw2 = FakeGateway(healthy=True, ws_bridge_endpoint="wss://good.example")
        rpc = FakeSSHDiscoveryRPC(resp=FakeListResp([gw1, gw2]))
        url = _discover_ssh_gateway(rpc, "sid-1")
        assert url == "wss://good.example/v1/ssh/sid-1"

    def test_http_bridge_becomes_ws(self):
        gw = FakeGateway(healthy=True, ws_bridge_endpoint="http://bridge.example")
        rpc = FakeSSHDiscoveryRPC(resp=FakeListResp([gw]))
        url = _discover_ssh_gateway(rpc, "sid-1")
        assert url == "ws://bridge.example/v1/ssh/sid-1"


# ---------------------------------------------------------------------------
# SSHConn
# ---------------------------------------------------------------------------


class TestSSHConn:
    def test_readable_and_writable(self):
        conn = SSHConn(FakeWS())
        assert conn.readable()
        assert conn.writable()

    def test_readinto_binary_frame(self):
        ws = FakeWS(frames=[(2, b"hello")])
        conn = SSHConn(ws)
        buf = bytearray(10)
        n = conn.readinto(buf)
        assert n == 5
        assert buf[:5] == b"hello"

    def test_readinto_close_frame_returns_zero(self):
        ws = FakeWS(frames=[(8, b"")])
        conn = SSHConn(ws)
        buf = bytearray(10)
        assert conn.readinto(buf) == 0

    def test_readinto_exception_returns_zero(self):
        ws = FakeWS(frames=[])  # will raise on recv_data
        conn = SSHConn(ws)
        buf = bytearray(10)
        assert conn.readinto(buf) == 0

    def test_readinto_leftover_bytes_remain(self):
        ws = FakeWS(frames=[(2, b"hello world")])
        conn = SSHConn(ws)
        buf = bytearray(5)
        n = conn.readinto(buf)
        assert n == 5
        assert buf[:5] == b"hello"
        # second read returns remainder without new recv_data
        buf2 = bytearray(10)
        n2 = conn.readinto(buf2)
        assert n2 == 6
        assert buf2[:6] == b" world"

    def test_write_delegates_to_send_binary(self):
        ws = FakeWS()
        conn = SSHConn(ws)
        n = conn.write(b"data")
        assert n == 4
        assert ws.sent == [b"data"]

    def test_write_empty_returns_zero(self):
        ws = FakeWS()
        conn = SSHConn(ws)
        assert conn.write(b"") == 0
        assert ws.sent == []

    def test_close_calls_ws_close(self):
        ws = FakeWS()
        conn = SSHConn(ws)
        conn.close()
        assert ws.closed
        assert conn.closed

    def test_close_is_idempotent(self):
        ws = FakeWS()
        conn = SSHConn(ws)
        conn.close()
        conn.close()  # should not raise

    def test_close_write_is_noop(self):
        conn = SSHConn(FakeWS())
        conn.close_write()  # no exception, no effect

    # paramiko socket-compat methods

    def test_settimeout_is_noop(self):
        conn = SSHConn(FakeWS())
        conn.settimeout(30)  # should not raise
        conn.settimeout(None)  # should not raise

    def test_recv_returns_bytes(self):
        ws = FakeWS(frames=[(2, b"hello")])
        conn = SSHConn(ws)
        data = conn.recv(10)
        assert data == b"hello"

    def test_recv_partial_reads(self):
        ws = FakeWS(frames=[(2, b"hello world")])
        conn = SSHConn(ws)
        first = conn.recv(5)
        assert first == b"hello"
        second = conn.recv(10)
        assert second == b" world"

    def test_send_delegates_to_write(self):
        ws = FakeWS()
        conn = SSHConn(ws)
        n = conn.send(b"data")
        assert n == 4
        assert ws.sent == [b"data"]

    def test_closed_property_mirrors_io_closed(self):
        conn = SSHConn(FakeWS())
        assert conn._closed is False
        conn.close()
        assert conn._closed is True


# ---------------------------------------------------------------------------
# _raise_ws_connect_error
# ---------------------------------------------------------------------------


class TestRaiseWsConnectError:
    def test_401_raises_unauthorized(self):
        with pytest.raises(UnauthorizedError):
            _raise_ws_connect_error(401, "unauthorized")

    def test_403_raises_permission_denied(self):
        with pytest.raises(PermissionDeniedError):
            _raise_ws_connect_error(403, "forbidden")

    def test_404_raises_session_not_found(self):
        with pytest.raises(SessionNotFoundError):
            _raise_ws_connect_error(404, "not found")

    def test_409_raises_invalid_state(self):
        with pytest.raises(InvalidStateError):
            _raise_ws_connect_error(409, "conflict")

    def test_other_raises_ssh_unavailable(self):
        with pytest.raises(SSHUnavailableError):
            _raise_ws_connect_error(500, "server error")

    def test_none_status_raises_ssh_unavailable(self):
        with pytest.raises(SSHUnavailableError):
            _raise_ws_connect_error(None, "generic failure")


# ---------------------------------------------------------------------------
# Client.ssh / Client.issue_ssh_cert
# ---------------------------------------------------------------------------


class TestClientSsh:
    def _client(self, gateway_explicit=False, gateway_url="wss://gw.example"):
        rpc = FakeRPC()
        client = Client(rpc=rpc, auth_token="tk_test")
        client.gateway_url = gateway_url
        client._gateway_explicit = gateway_explicit
        return client, rpc

    def test_ssh_with_explicit_override_url(self):
        client, rpc = self._client(gateway_explicit=False)
        fake_ws = FakeWS()

        with patch("tenki_sandbox.ssh.open_ssh_conn") as mock_open:
            mock_open.return_value = SSHConn(fake_ws)
            conn = client.ssh("sid-1", gateway_url="wss://override.example")
            mock_open.assert_called_once()
            kwargs = mock_open.call_args
            assert kwargs[1]["override_gateway_url"] == "wss://override.example"
            assert kwargs[0][1] == "sid-1"

    def test_ssh_without_override_uses_gateway_url(self):
        client, rpc = self._client(gateway_explicit=False)
        fake_ws = FakeWS()

        with patch("tenki_sandbox.ssh.open_ssh_conn") as mock_open:
            mock_open.return_value = SSHConn(fake_ws)
            client.ssh("sid-1")
            kwargs = mock_open.call_args
            assert kwargs[0][2] == "wss://gw.example"
            assert kwargs[1]["override_gateway_url"] is None

    def test_ssh_skips_discovery_when_gateway_explicit(self):
        client, rpc = self._client(gateway_explicit=True)
        fake_ws = FakeWS()

        with patch("tenki_sandbox.ssh.open_ssh_conn") as mock_open:
            mock_open.return_value = SSHConn(fake_ws)
            client.ssh("sid-1")
            kwargs = mock_open.call_args
            assert kwargs[1]["gateway_address_explicit"] is True


class TestOpenSshConnSuppressOrigin:
    """open_ssh_conn must pass suppress_origin=True to ws.connect() to avoid
    the gateway's checkWebSocketOrigin rejecting non-preview-domain origins."""

    def test_suppress_origin_passed_to_ws_connect(self):
        from tenki_sandbox.ssh import open_ssh_conn

        fake_ws = MagicMock()
        fake_ws_lib = MagicMock()
        fake_ws_lib.WebSocket.return_value = fake_ws

        fake_rpc = MagicMock()
        fake_rpc.list_active_ssh_gateways.return_value = FakeListResp([])

        # open_ssh_conn does a local `import websocket` at call time, so
        # injecting into sys.modules is sufficient — no module reload needed.
        with patch.dict("sys.modules", {"websocket": fake_ws_lib}):
            open_ssh_conn(
                fake_rpc,
                "sid-1",
                "ws://gateway.example",
                "tk_test",
                gateway_address_explicit=True,
            )

        call_kwargs = fake_ws.connect.call_args[1]
        assert call_kwargs.get("suppress_origin") is True


class TestClientIssueSshCert:
    def _client(self):
        rpc = FakeRPC()
        client = Client(rpc=rpc, auth_token="tk_test")
        return client, rpc

    def test_maps_response_to_sshcert(self):
        client, rpc = self._client()
        rpc.issue_ssh_cert_resp = ssh_pb.IssueSandboxSSHCertResponse(
            ssh_cert="cert-data",
            ca_pub="ca-pub-data",
            cert_serial="serial-1",
        )
        cert = client.issue_ssh_cert("sid-1", "ssh-ed25519 AAAA")
        assert isinstance(cert, SSHCert)
        assert cert.ssh_cert == "cert-data"
        assert cert.ca_pub == "ca-pub-data"
        assert cert.cert_serial == "serial-1"
        assert cert.expires_at is None

    def test_strips_session_id_and_public_key(self):
        client, rpc = self._client()
        captured = []

        original = rpc.issue_ssh_cert

        def capture(req):
            captured.append(req)
            return ssh_pb.IssueSandboxSSHCertResponse(ssh_cert="c", ca_pub="p")

        rpc.issue_ssh_cert = capture

        client.issue_ssh_cert("  sid-1  ", "  ssh-ed25519 AAAA  ")
        assert captured[0].session_id == "sid-1"
        assert captured[0].public_key == "ssh-ed25519 AAAA"

    def test_ttl_sets_requested_ttl(self):
        client, rpc = self._client()
        captured = []

        def capture(req):
            captured.append(req)
            return ssh_pb.IssueSandboxSSHCertResponse(ssh_cert="c", ca_pub="p")

        rpc.issue_ssh_cert = capture

        client.issue_ssh_cert("sid-1", "ssh-ed25519 AAAA", ttl=3600.0)
        req = captured[0]
        assert req.HasField("requested_ttl")
        assert req.requested_ttl.seconds == 3600

    def test_no_ttl_leaves_requested_ttl_unset(self):
        client, rpc = self._client()
        captured = []

        def capture(req):
            captured.append(req)
            return ssh_pb.IssueSandboxSSHCertResponse(ssh_cert="c", ca_pub="p")

        rpc.issue_ssh_cert = capture

        client.issue_ssh_cert("sid-1", "ssh-ed25519 AAAA")
        req = captured[0]
        assert not req.HasField("requested_ttl")


# ---------------------------------------------------------------------------
# Sandbox.ssh / Sandbox.issue_ssh_cert
# ---------------------------------------------------------------------------


class TestSandboxSshDelegation:
    def _sandbox(self):
        rpc = FakeRPC()
        client = Client(rpc=rpc, auth_token="tk_test")
        client.gateway_url = "wss://gw.example"
        client._gateway_explicit = False
        sandbox = client.create(workspace_id="ws-1", wait=False)
        return sandbox, client, rpc

    def test_sandbox_ssh_delegates_to_client(self):
        sandbox, client, rpc = self._sandbox()
        with patch.object(client, "ssh") as mock_ssh:
            mock_ssh.return_value = SSHConn(FakeWS())
            conn = sandbox.ssh()
            mock_ssh.assert_called_once_with("session-1", gateway_url=None)

    def test_sandbox_ssh_passes_gateway_url(self):
        sandbox, client, rpc = self._sandbox()
        with patch.object(client, "ssh") as mock_ssh:
            mock_ssh.return_value = SSHConn(FakeWS())
            sandbox.ssh(gateway_url="wss://override.example")
            mock_ssh.assert_called_once_with("session-1", gateway_url="wss://override.example")

    def test_sandbox_issue_ssh_cert_delegates_to_client(self):
        sandbox, client, rpc = self._sandbox()
        expected = SSHCert(ssh_cert="c", ca_pub="p")
        with patch.object(client, "issue_ssh_cert", return_value=expected) as mock_issue:
            cert = sandbox.issue_ssh_cert("ssh-ed25519 AAAA")
            mock_issue.assert_called_once_with("session-1", "ssh-ed25519 AAAA", ttl=None)
            assert cert is expected

    def test_sandbox_issue_ssh_cert_passes_ttl(self):
        sandbox, client, rpc = self._sandbox()
        expected = SSHCert(ssh_cert="c", ca_pub="p")
        with patch.object(client, "issue_ssh_cert", return_value=expected) as mock_issue:
            sandbox.issue_ssh_cert("ssh-ed25519 AAAA", ttl=600.0)
            mock_issue.assert_called_once_with("session-1", "ssh-ed25519 AAAA", ttl=600.0)


# ---------------------------------------------------------------------------
# Public API exports
# ---------------------------------------------------------------------------


class TestPublicExports:
    def test_sshconn_exported(self):
        assert tenki_sandbox.SSHConn is SSHConn

    def test_sshcert_exported(self):
        assert tenki_sandbox.SSHCert is SSHCert

    def test_sshunavailableerror_exported(self):
        assert tenki_sandbox.SSHUnavailableError is SSHUnavailableError


# --------------------------------------------------------------------------- SSH


@pytest.mark.parametrize("session_id", ["", "   "])
async def test_async_empty_session_skips_ssh_discovery(session_id):
    rpc = _FakeSSHDiscoveryRPC()
    assert await _discover_async_ssh_gateway(rpc, session_id) == ""
    assert rpc.calls == []


async def test_async_ssh_read_write_close(monkeypatch):
    fake = _FakeWS([b"hello", b"world"])
    captured = {}

    async def fake_connect(url, **kwargs):
        captured["url"] = url
        captured["headers"] = kwargs.get("additional_headers")
        return fake

    monkeypatch.setattr("websockets.connect", fake_connect)

    conn = await open_ssh_conn(None, "sess-1", "wss://gw.example", "tk_test", gateway_address_explicit=True)
    assert isinstance(conn, AsyncSSHConn)
    assert captured["url"] == "wss://gw.example/v1/ssh/sess-1"
    assert captured["headers"]["authorization"] == "Bearer tk_test"

    assert await conn.read() == b"hello"
    assert await conn.read() == b"world"
    assert await conn.read() == b""  # EOF

    await conn.write(b"ping")
    assert fake.sent == [b"ping"]

    await conn.close()
    assert fake.closed


def test_ws_header_kwarg_selects_by_signature():
    from tenki_sandbox.aio.ssh import _ws_header_kwarg

    def modern(uri, *, additional_headers=None, max_size=None):  # websockets>=14
        ...

    def legacy(uri, *, extra_headers=None, max_size=None):  # websockets 12.x/13.x
        ...

    assert _ws_header_kwarg(modern) == "additional_headers"
    assert _ws_header_kwarg(legacy) == "extra_headers"


async def test_async_ssh_uses_extra_headers_on_legacy_websockets(monkeypatch):
    # websockets 12.x/13.x top-level connect only accepts extra_headers; passing
    # additional_headers would TypeError and kill async SSH.
    captured = {}
    fake = _FakeWS([b"SSH-2.0-x\r\n"])

    async def legacy_connect(url, *, extra_headers=None, max_size=None):
        captured["extra_headers"] = extra_headers
        return fake

    monkeypatch.setattr("websockets.connect", legacy_connect)

    conn = await open_ssh_conn(None, "sess-1", "wss://gw.example", "tk_test", gateway_address_explicit=True)
    assert isinstance(conn, AsyncSSHConn)
    assert captured["extra_headers"]["authorization"] == "Bearer tk_test"
    await conn.close()


async def test_async_ssh_clean_close_is_eof(monkeypatch):
    import websockets

    fake = _FakeWS([b"out"], close_exc=websockets.exceptions.ConnectionClosedOK(None, None))

    async def fake_connect(url, **kwargs):
        return fake

    monkeypatch.setattr("websockets.connect", fake_connect)
    conn = await open_ssh_conn(None, "s", "wss://gw", "tk_test", gateway_address_explicit=True)
    assert await conn.read() == b"out"
    assert await conn.read() == b""  # normal closure -> clean EOF


async def test_async_ssh_abnormal_close_raises(monkeypatch):
    import websockets

    # non-1000/1001 close mid-stream must surface, not look like a clean EOF.
    fake = _FakeWS([b"partial"], close_exc=websockets.exceptions.ConnectionClosedError(None, None))

    async def fake_connect(url, **kwargs):
        return fake

    monkeypatch.setattr("websockets.connect", fake_connect)
    conn = await open_ssh_conn(None, "s", "wss://gw", "tk_test", gateway_address_explicit=True)
    assert await conn.read() == b"partial"
    with pytest.raises(SSHUnavailableError):
        await conn.read()


async def test_async_ssh_drops_text_frames(monkeypatch):
    # A text frame from the gateway/proxy must not be injected into the binary
    # SSH stream; it is dropped like the sync client's non-BINARY opcode filter.
    fake = _FakeWS([b"bin1", "text-drop-me", b"bin2"])

    async def fake_connect(url, **kwargs):
        return fake

    monkeypatch.setattr("websockets.connect", fake_connect)

    conn = await open_ssh_conn(None, "sess-1", "wss://gw.example", "tk_test", gateway_address_explicit=True)
    assert await conn.read() == b"bin1"
    assert await conn.read() == b"bin2"  # text frame skipped, not b"text-drop-me"
    assert await conn.read() == b""  # EOF


async def test_async_ssh_connect_error_maps_status(monkeypatch):
    class Boom(Exception):
        def __init__(self):
            super().__init__("unauthorized")
            self.response = type("R", (), {"status_code": 401})()

    async def fake_connect(url, **kwargs):
        raise Boom()

    monkeypatch.setattr("websockets.connect", fake_connect)
    with pytest.raises(UnauthorizedError):
        await open_ssh_conn(None, "sess-1", "wss://gw.example", "tk_test", gateway_address_explicit=True)


# -------------------------------------------------------------------------- dial


class _DialRPC:
    def dial(self, requests, **kwargs):
        async def gen():
            first = await requests.__anext__()
            assert first.WhichOneof("payload") == "open"
            yield pb.DialResponse(opened=pb.DialOpened())
            async for frame in requests:
                kind = frame.WhichOneof("payload")
                if kind == "data":
                    yield pb.DialResponse(data=bytes(frame.data))  # echo
                elif kind == "half_close":
                    yield pb.DialResponse(closed=pb.DialClosed())
                    return

        return gen()


async def test_async_dial_round_trip():
    conn = await open_dial_conn(_DialRPC(), "sess-1", "/run/app.sock")
    assert isinstance(conn, AsyncDialConn)
    await conn.write(b"hi")
    assert await asyncio.wait_for(conn.read(), timeout=5) == b"hi"
    await conn.aclose()


async def test_async_dial_close_is_aclose_alias():
    # close() aliases aclose() for naming consistency with AsyncSSHConn/tunnel.
    assert AsyncDialConn.close is AsyncDialConn.aclose
    conn = await open_dial_conn(_DialRPC(), "sess-1", "/run/app.sock")
    await conn.close()
    assert conn._closed is True


# ------------------------------------------------------------------------ tunnel


async def _start_echo_server():
    async def handle(reader, writer):
        while True:
            data = await reader.read(1024)
            if not data:
                break
            writer.write(data)
            await writer.drain()
        writer.close()

    server = await asyncio.start_server(handle, "127.0.0.1", 0)
    port = server.sockets[0].getsockname()[1]
    return server, port


class _TunnelRPC:
    def __init__(self):
        self.received = []

    def host_port_tunnel(self, requests, **kwargs):
        received = self.received

        async def gen():
            await requests.__anext__()  # open
            yield pb.HostPortTunnelResponse(
                opened=pb.HostPortTunnelOpened(sandbox_port=5555, sandbox_address="10.0.0.1:5555")
            )
            yield pb.HostPortTunnelResponse(accept=pb.HostPortTunnelAccept(sub_stream_id=1))
            yield pb.HostPortTunnelResponse(data=pb.HostPortTunnelData(sub_stream_id=1, payload=b"ping"))
            async for frame in requests:
                kind = frame.WhichOneof("payload")
                received.append(kind)
                if kind == "data":
                    received.append(bytes(frame.data.payload))
                    break
            yield pb.HostPortTunnelResponse(terminated=pb.HostPortTunnelTerminated(detail="done"))

        return gen()


async def test_async_host_port_tunnel_round_trip():
    server, port = await _start_echo_server()
    try:
        rpc = _TunnelRPC()
        tunnel = await open_host_port_tunnel(rpc, "sess-1", f"127.0.0.1:{port}")
        assert tunnel.sandbox_port == 5555
        assert tunnel.sandbox_address == "10.0.0.1:5555"

        await asyncio.wait_for(tunnel.terminated.wait(), timeout=5)
        # engine-side received the echoed "ping" back from the host connection
        assert b"ping" in rpc.received
        assert tunnel._termination is not None
        await tunnel.close()
    finally:
        server.close()
        await server.wait_closed()


class _StableTunnelRPC:
    """Opens and stays connected (no terminated frame) until the SDK closes."""

    def host_port_tunnel(self, requests, **kwargs):
        async def gen():
            await requests.__anext__()
            yield pb.HostPortTunnelResponse(
                opened=pb.HostPortTunnelOpened(sandbox_port=7777, sandbox_address="10.0.0.2:7777")
            )
            async for _ in requests:  # drains until close() feeds the None sentinel
                pass

        return gen()


async def test_async_callback_task_is_strongly_referenced_until_done():
    # asyncio only weakly references create_task results; the tunnel must hold a
    # strong ref or a not-yet-run async callback can be GC'd and never fire.
    from tenki_sandbox.aio import tunnel

    ran = asyncio.Event()

    async def cb(_):
        ran.set()

    before = len(tunnel._cb_tasks)
    tunnel._invoke_cb(cb, None)
    assert len(tunnel._cb_tasks) == before + 1  # strong ref held while pending

    await asyncio.wait_for(ran.wait(), timeout=1)
    await asyncio.sleep(0)  # let the done-callback run
    assert len(tunnel._cb_tasks) == before  # discarded on completion


async def test_async_callback_exception_is_retrieved_and_swallowed():
    # A raising async callback must not leak a "Task exception was never
    # retrieved" traceback; the done-callback retrieves it (matches sync swallow).
    from tenki_sandbox.aio import tunnel

    async def boom(_):
        raise RuntimeError("callback bug")

    before = set(tunnel._cb_tasks)
    tunnel._invoke_cb(boom, None)
    new = tunnel._cb_tasks - before
    assert len(new) == 1
    task = next(iter(new))

    await asyncio.sleep(0)
    await asyncio.sleep(0)  # let the task run + done-callback fire
    assert task.done()
    assert isinstance(task.exception(), RuntimeError)  # retrieved, no dangling warning
    assert task not in tunnel._cb_tasks  # discarded


async def test_async_resilient_tunnel_on_terminated_async_callback_fires():
    resilient = await open_resilient_host_port_tunnel(_StableTunnelRPC(), "sess-1", "127.0.0.1:1")
    fired = asyncio.Event()

    async def on_term(_term):
        fired.set()

    resilient.on_terminated(on_term)
    await resilient.close()
    await asyncio.wait_for(fired.wait(), timeout=2)


async def test_fake_tunnel_is_lightweight_terminated_standin():
    # The reconnect loop's failed-attempt stand-in must be the lightweight
    # _FakeTunnel (terminated Event + _termination), not a full AsyncHostPortTunnel.
    from tenki_sandbox.aio.tunnel import AsyncHostPortTunnel, _FakeTunnel
    from tenki_sandbox.models import TunnelTermination

    fake = _FakeTunnel(TunnelTermination(reason="transport_error"))
    fake.terminated.set()
    assert not isinstance(fake, AsyncHostPortTunnel)
    assert fake.terminated.is_set()
    assert fake._termination.reason == "transport_error"


async def test_substream_done_callback_retrieves_exception():
    # A real (non-cancelled) substream failure must be retrieved by the done
    # callback, not left dangling — matches _discard_cb_task.
    from tenki_sandbox.aio.tunnel import AsyncHostPortTunnel

    t = AsyncHostPortTunnel(sandbox_port=0, sandbox_address="", outbound=asyncio.Queue(), host_addr="x")

    async def boom():
        raise RuntimeError("substream failed")

    task = asyncio.create_task(boom())
    t._substream_tasks.add(task)
    task.add_done_callback(t._discard_substream_task)

    await asyncio.sleep(0)
    await asyncio.sleep(0)
    assert task.done() and isinstance(task.exception(), RuntimeError)  # retrieved
    assert task not in t._substream_tasks  # discarded


async def test_async_resilient_tunnel_open_and_close():
    resilient = await open_resilient_host_port_tunnel(_StableTunnelRPC(), "sess-1", "127.0.0.1:1")
    assert resilient.sandbox_port == 7777
    assert resilient.endpoint() == (resilient.sandbox_address, 7777)
    assert resilient.state == "connected"
    await resilient.close()
    assert resilient.terminated.is_set()
    assert resilient.state == "terminated"
    assert resilient.endpoint() == (resilient.sandbox_address, 7777)


async def test_async_tunnel_on_terminated_callback_fires():
    server, port = await _start_echo_server()
    try:
        tunnel = await open_host_port_tunnel(_TunnelRPC(), "sess-1", f"127.0.0.1:{port}")
        seen = asyncio.Event()
        tunnel.on_terminated(lambda term: seen.set())
        await asyncio.wait_for(seen.wait(), timeout=5)
    finally:
        server.close()
        await server.wait_closed()
