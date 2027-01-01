from __future__ import annotations

import re
import threading
import time
from datetime import datetime, timezone
from typing import Iterable

import grpc
from google.protobuf.message import Message

from ._client_metadata import CLIENT_METADATA
from ._pb import pb
from ._transport import CHANNEL_OPTIONS, grpc_target
from .errors import InvalidStateError, SessionTerminatedError

DATA_PLANE_CREDENTIAL_HEADER = "x-tenki-session-cert"

_shared_channels_lock = threading.Lock()
_shared_channels: dict[tuple[str, bool], list] = {}


class _DataPlaneEndpointHints:
    def __init__(self) -> None:
        self._condition = threading.Condition()
        self._endpoint = ""
        self._resolving = False

    def remember(self, endpoint: str) -> None:
        endpoint = endpoint.strip()
        if not endpoint:
            return
        with self._condition:
            self._endpoint = endpoint
            self._condition.notify_all()

    def current(self) -> str:
        with self._condition:
            return self._endpoint

    def clear(self) -> None:
        with self._condition:
            self._endpoint = ""

    def resolve(self, resolve) -> str:
        with self._condition:
            while self._resolving and not self._endpoint:
                self._condition.wait()
            if self._endpoint:
                return self._endpoint
            self._resolving = True
        try:
            endpoint = resolve().strip()
            self.remember(endpoint)
            return endpoint
        finally:
            with self._condition:
                self._resolving = False
                self._condition.notify_all()


def lane_channel_options(lane: int) -> tuple:
    """Channel options for a data-plane lane; lanes above 0 get their own connection to the host."""
    if lane == 0:
        return CHANNEL_OPTIONS
    # grpc-core otherwise shares one subchannel (TCP connection) between channels to the same target.
    return CHANNEL_OPTIONS + (("grpc.use_local_subchannel_pool", 1), ("luxor.data_plane_lane", lane))


def _acquire_shared_channel(endpoint: str, lane: int):
    target, secure = grpc_target(endpoint)
    key = (target, secure, lane)
    options = lane_channel_options(lane)
    with _shared_channels_lock:
        shared = _shared_channels.get(key)
        if shared is None:
            channel = (
                grpc.secure_channel(target, grpc.ssl_channel_credentials(), options=options)
                if secure
                else grpc.insecure_channel(target, options=options)
            )
            shared = [channel, 0]
            _shared_channels[key] = shared
        shared[1] += 1

    closed = False

    def release() -> None:
        nonlocal closed
        with _shared_channels_lock:
            if closed:
                return
            closed = True
            shared[1] -= 1
            if shared[1] > 0 or _shared_channels.get(key) is not shared:
                return
            del _shared_channels[key]
        shared[0].close()

    return shared[0], release


# Keep a warmed candidate channel pooled long enough for a session placed on that host to reuse it.
_DATA_PLANE_WARM_HOLD_SECONDS = 30.0
_DATA_PLANE_WARM_TIMEOUT_SECONDS = 10.0
_DATA_PLANE_WARM_MAX_ENDPOINTS = 8


def warm_data_plane_endpoints(endpoints: Iterable[str]) -> None:
    """Open shared channels to candidate hosts before placement; no RPC is sent."""
    for endpoint in list(endpoints)[:_DATA_PLANE_WARM_MAX_ENDPOINTS]:
        endpoint = endpoint.strip()
        if not endpoint.startswith("https://"):
            continue
        try:
            key = (*grpc_target(endpoint), 0)
        except Exception:
            continue
        with _shared_channels_lock:
            if key in _shared_channels:
                continue
        channel, release = _acquire_shared_channel(endpoint, 0)

        def _warm(channel=channel, release=release) -> None:
            try:
                grpc.channel_ready_future(channel).result(timeout=_DATA_PLANE_WARM_TIMEOUT_SECONDS)
            except Exception:
                pass
            timer = threading.Timer(_DATA_PLANE_WARM_HOLD_SECONDS, release)
            timer.daemon = True
            timer.start()

        threading.Thread(target=_warm, name="tenki-dp-warm", daemon=True).start()


def _rpc_error_message(err) -> str:
    details = getattr(err, "details", None)
    if callable(details):
        try:
            return str(details())
        except Exception:
            pass
    return str(err)


def _credential_error_state(err) -> str:
    match = re.search(
        r"\bstate\s*=\s*([A-Z_]+)(?=[\s)]|$)", _rpc_error_message(err), re.IGNORECASE
    )
    return match.group(1).upper() if match else ""


def _credential_error_is_retryable(err: Exception) -> bool:
    # Its own ``retryable`` means retrying on a fresh session; this one is gone.
    if isinstance(err, SessionTerminatedError):
        return False
    # A paused session needs a foreground operation to resume it.
    if isinstance(err, InvalidStateError) and _credential_error_state(err) == "PAUSED":
        return False
    for candidate in (err, getattr(err, "__cause__", None)):
        if isinstance(candidate, grpc.RpcError):
            if candidate.code() != grpc.StatusCode.FAILED_PRECONDITION:
                return False
            return _credential_error_state(candidate) != "PAUSED"
    return True


def _session_may_still_start(err: Exception) -> bool:
    """A paused or shut down session needs a resume; any other not-running state can still settle on its own."""
    return isinstance(err, InvalidStateError) and _credential_error_state(err) not in ("PAUSED", "USER_SHUTDOWN")


def _is_edge_not_ready(err) -> bool:
    code = err.code() if hasattr(err, "code") and callable(err.code) else None
    name = getattr(code, "name", str(code))
    if name == "UNIMPLEMENTED" and "404" in str(err):
        return True
    # While the edge re-applies the per-session route (e.g. right after resume),
    # Edge can reset the TLS handshake instead of serving a plain 404.
    return name == "UNAVAILABLE" and (
        "Handshake read failed" in str(err) or "Connection reset" in str(err)
    )


class DataPlaneCredentialManager:
    def __init__(self, sandbox, credential=None, endpoint: str = "") -> None:
        self._sandbox = sandbox
        self._credential = ""
        # The endpoint ``_credential`` was minted for. A data-plane credential
        # authorizes one session on one node, so it is only ever attached to a
        # request aimed at that endpoint. An empty value means the engine
        # returned it before the endpoint was known, and the first endpoint the
        # session resolves to adopts it.
        self._endpoint = ""
        self._expires_at: datetime | None = None
        self._stopped = threading.Event()
        self._lock = threading.Lock()
        if credential is not None:
            self.set(credential, endpoint)

    def current(self) -> str:
        with self._lock:
            return self._credential

    def current_for(self, endpoint: str) -> tuple[str, bool]:
        """The credential and whether it may be sent to ``endpoint``."""
        with self._lock:
            if not self._credential:
                return "", True
            if self._endpoint != endpoint:
                return "", False
            return self._credential, True

    def expired(self) -> bool:
        with self._lock:
            return self._expires_at is not None and self._expires_at <= datetime.now(timezone.utc)

    def adopt_endpoint(self, endpoint: str) -> None:
        """Bind an unbound credential to the first endpoint that resolves."""
        with self._lock:
            if self._credential and not self._endpoint:
                self._endpoint = endpoint

    def set(self, credential, endpoint: str = "") -> None:
        if credential is None or not getattr(credential, "credential", ""):
            return
        if self._stopped.is_set():
            return
        with self._lock:
            self._credential = credential.credential
            self._endpoint = endpoint
            self._expires_at = (
                credential.expires_at.ToDatetime(tzinfo=timezone.utc)
                if credential.HasField("expires_at")
                else None
            )
        self._schedule()

    def stop(self) -> None:
        self._stopped.set()

    def _schedule(self) -> None:
        with self._lock:
            expires_at = self._expires_at
        if expires_at is None or self._stopped.is_set():
            return
        remaining = max(1.0, (expires_at - datetime.now(timezone.utc)).total_seconds())
        thread = threading.Thread(
            target=self._renew_loop, args=(remaining / 2,), daemon=True
        )
        thread.start()

    def _renew_loop(self, delay: float) -> None:
        if self._stopped.wait(delay):
            return
        backoff = 1.0
        while not self._stopped.is_set():
            try:
                # Go through the sandbox so a renewal that relocates the session
                # rebuilds the transport for the new node. Minting here and
                # dropping the endpoint would leave the credential bound to a
                # node this manager's rpc no longer targets.
                self._sandbox._renew_data_plane()
                return
            except Exception as err:
                if not _credential_error_is_retryable(err):
                    return
            if self._stopped.wait(backoff):
                return
            backoff = min(backoff * 2, 30.0)


class DataPlaneCredentialMisroutedError(PermissionError):
    """A data-plane credential was about to be sent to the wrong destination.

    A credential authorizes one session on one node. Attaching it to a request
    for another session, or to a client aimed at another endpoint, would
    disclose it, so the request is refused before it leaves the process.
    """


def _request_session_id(request, depth: int = 3) -> str:
    session_id = getattr(request, "session_id", None)
    if isinstance(session_id, str) and session_id:
        return session_id
    if depth > 0 and isinstance(request, Message):
        for _, value in request.ListFields():
            if isinstance(value, Message):
                nested = _request_session_id(value, depth - 1)
                if nested:
                    return nested
    return ""


def _validate_request_session(session_id: str, request) -> None:
    requested = _request_session_id(request)
    if requested and requested != session_id:
        raise DataPlaneCredentialMisroutedError(
            f"refusing to send a data-plane credential to the wrong destination: "
            f"request targets session {requested} on a client credentialed for "
            f"session {session_id}"
        )


def _authorize_data_plane_request(
    credentials, endpoint: str, session_id: str, request
) -> str:
    _validate_request_session(session_id, request)
    credential, bound = credentials.current_for(endpoint)
    if not bound:
        raise DataPlaneCredentialMisroutedError(
            f"refusing to send a data-plane credential to the wrong destination: "
            f"credential was minted for another endpoint, not {endpoint}"
        )
    return credential.strip()


class GrpcDataPlaneRPC:
    _methods = {
        "run": "Run",
        "write_file": "WriteFile",
        "read_file": "ReadFile",
        "read_file_stream": "ReadFileStream",
        "write_file_stream": "WriteFileStream",
        "stat": "Stat",
        "mkdir": "Mkdir",
        "remove": "Remove",
        "list": "List",
        "dial": "Dial",
        "host_port_tunnel": "HostPortTunnel",
    }

    def __init__(
        self,
        endpoint: str,
        credentials: DataPlaneCredentialManager,
        session_id: str = "",
        lane: int = 0,
    ) -> None:
        from tenki_sandbox._internal.proto.tenki.sandbox.v1 import sandbox_pb2_grpc

        self.endpoint = endpoint
        self._channel, self._release_channel = _acquire_shared_channel(endpoint, lane)
        self._stub = sandbox_pb2_grpc.SandboxSessionDataPlaneServiceStub(self._channel)
        self._credentials = credentials
        self._session_id = session_id
        self._lanes: list[GrpcDataPlaneRPC] = []
        self._lanes_lock = threading.Lock()
        self._closed = False

    def lanes(self, count: int) -> list:
        """This RPC followed by up to ``count - 1`` RPCs on their own connections to the same host."""
        with self._lanes_lock:
            if self._closed:
                return [self]
            while len(self._lanes) < count - 1:
                self._lanes.append(
                    GrpcDataPlaneRPC(self.endpoint, self._credentials, self._session_id, len(self._lanes) + 1)
                )
            return [self, *self._lanes[: count - 1]]

    def close(self) -> None:
        with self._lanes_lock:
            self._closed = True
            lanes, self._lanes = self._lanes, []
        for lane in lanes:
            lane.close()
        self._release_channel()

    def ensure_serving(self, session_id: str, *, attempts: int = 24) -> None:
        # The engine publishes the per-session edge route synchronously but Edge
        # applies config asynchronously, so an early request can get the edge's
        # plain HTTP 404. Probe with a cheap Stat until any non-404 response
        # proves the route is serving (mirrors the Go SDK's ensureDataPlaneServing).
        last = None
        for attempt in range(attempts):
            try:
                self.stat(pb.StatRequest(session_id=session_id, path="/home/tenki"))
                return
            except grpc.RpcError as err:
                if not _is_edge_not_ready(err):
                    return
                last = err
            time.sleep(min(0.05 * (attempt + 1), 0.75))
        if last is not None:
            raise last

    def __getattr__(self, name: str):
        rpc_name = self._methods.get(name)
        if not rpc_name:
            raise AttributeError(name)
        method = getattr(self._stub, rpc_name)

        def call(request, *args, **kwargs):
            metadata = tuple(kwargs.pop("metadata", ()))
            credential = _authorize_data_plane_request(
                self._credentials, self.endpoint, self._session_id, request
            )
            if credential:
                metadata += ((DATA_PLANE_CREDENTIAL_HEADER, credential),)
            metadata += CLIENT_METADATA
            wrapped = _wrap_request(name, request, self._session_id)
            progress = kwargs.pop("_upload_progress", None)
            if progress is None:
                resp = method(wrapped, *args, metadata=metadata, **kwargs)
            else:
                resp = progress.wait(method.future(wrapped, *args, metadata=metadata, **kwargs))
            return _unwrap_response(name, resp)

        call._accepts_upload_progress = True
        return call


# Single source of truth for the data-plane rpc-name -> envelope message-type
# mapping, shared by the sync and async transports (aio imports the atomic
# helpers) so a new/renamed RPC is wrapped identically by both.
_STREAM_REQUEST_TYPES = {
    "run": pb.SandboxSessionDataPlaneServiceRunRequest,
    "dial": pb.SandboxSessionDataPlaneServiceDialRequest,
    "host_port_tunnel": pb.SandboxSessionDataPlaneServiceHostPortTunnelRequest,
    "write_file_stream": pb.SandboxSessionDataPlaneServiceWriteFileStreamRequest,
}
_UNARY_REQUEST_TYPES = {
    "read_file": pb.SandboxSessionDataPlaneServiceReadFileRequest,
    "write_file": pb.SandboxSessionDataPlaneServiceWriteFileRequest,
    "read_file_stream": pb.SandboxSessionDataPlaneServiceReadFileStreamRequest,
    "stat": pb.SandboxSessionDataPlaneServiceStatRequest,
    "mkdir": pb.SandboxSessionDataPlaneServiceMkdirRequest,
    "remove": pb.SandboxSessionDataPlaneServiceRemoveRequest,
    "list": pb.SandboxSessionDataPlaneServiceListRequest,
}
# RPCs whose response payload is carried on `.frame` (byte streams) vs `.response`.
_FRAME_RESPONSE = frozenset({"run", "dial", "host_port_tunnel"})


def _wrap_frame(name: str, frame):
    """Wrap a single client-stream frame in its per-RPC request envelope."""
    return _STREAM_REQUEST_TYPES[name](frame=frame)


def _wrap_unary_request(name: str, request):
    """Wrap a single unary request in its per-RPC envelope (identity if none)."""
    msg = _UNARY_REQUEST_TYPES.get(name)
    return msg(request=request) if msg is not None else request


def _unwrap_field(name: str) -> str:
    """Response field carrying the payload: `frame` for byte streams else `response`."""
    return "frame" if name in _FRAME_RESPONSE else "response"


def _wrap_request(name: str, request, session_id: str):
    if name in _STREAM_REQUEST_TYPES:

        def frames():
            for frame in request:
                _validate_request_session(session_id, frame)
                yield _wrap_frame(name, frame)

        return frames()
    return _wrap_unary_request(name, request)


def _unwrap_response(name: str, response):
    if name in {"run", "dial", "host_port_tunnel", "read_file_stream"}:
        return _unwrap_stream(response, _unwrap_field(name))
    if name in {
        "write_file_stream",
        "read_file",
        "write_file",
        "stat",
        "mkdir",
        "remove",
        "list",
    }:
        return response.response
    return response


class _UnwrappedStream:
    """Yields each message's payload field; cancel() reaches the gRPC call so a consumer can bound the stream."""

    def __init__(self, stream: Iterable, field: str) -> None:
        self._stream = stream
        self._items = iter(stream)
        self._field = field

    def __iter__(self):
        return self

    def __next__(self):
        return getattr(next(self._items), self._field)

    def cancel(self) -> None:
        cancel = getattr(self._stream, "cancel", None)
        if callable(cancel):
            cancel()

    # A consumer that stops early closes the stream; cancelling a finished call is a no-op.
    close = cancel


def _unwrap_stream(stream: Iterable, field: str) -> _UnwrappedStream:
    return _UnwrappedStream(stream, field)
