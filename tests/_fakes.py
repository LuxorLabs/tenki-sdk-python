"""RPC doubles for synchronous and asynchronous SDK tests."""

from __future__ import annotations

import threading
from datetime import datetime, timezone
from types import SimpleNamespace

import grpc
from google.protobuf.timestamp_pb2 import Timestamp

from tenki_sandbox import GiB
from tenki_sandbox._pb import pb, registry_pb, template_pb
from tenki_sandbox.errors import _grpc_status_message_class


class FakeRPCError(Exception):
    def __init__(self, code_name: str, details: str = ""):
        super().__init__(details or code_name)
        self._code_name = code_name
        self._details = details or code_name

    def code(self):
        return type("Code", (), {"name": self._code_name})()

    def details(self):
        return self._details


def session(state=pb.SESSION_STATE_RUNNING, sid="session-1"):
    return pb.SandboxSession(
        id=sid,
        state=state,
        owner_type="SERVICE",
        owner_id="self",
        name="test",
        workspace_id="ws-1",
    )


class FakeControlRPC:
    """Async control-plane fake. Data-plane bootstrap disabled by default."""

    def __init__(self, *, data_plane_endpoint: str = ""):
        self.requests: dict[str, list] = {}
        self.get_states = [pb.SESSION_STATE_RUNNING]
        self.wait_states = [pb.SESSION_STATE_RUNNING]
        self.wait_unimplemented = False
        self._data_plane_endpoint = data_plane_endpoint
        self.create_state = pb.SESSION_STATE_CREATING
        self.create_route_status = pb.DATA_PLANE_ROUTE_STATUS_UNSPECIFIED
        self.create_credential = None
        self.wait_data_plane_endpoint = ""
        self.wait_data_plane_credential = None
        self.wait_route_status = pb.DATA_PLANE_ROUTE_STATUS_UNSPECIFIED
        self.closed = False

    def _record(self, name, req):
        self.requests.setdefault(name, []).append(req)

    async def create_session(self, req):
        self._record("create_session", req)
        resp = pb.CreateSessionResponse(
            session=session(self.create_state),
            data_plane_endpoint=self._data_plane_endpoint,
            route_status=self.create_route_status,
        )
        if self.create_credential is not None:
            resp.credential.CopyFrom(self.create_credential)
        return resp

    async def get_session(self, req):
        self._record("get_session", req)
        state = self.get_states.pop(0) if self.get_states else pb.SESSION_STATE_RUNNING
        return pb.GetSessionResponse(session=session(state))

    async def get_session_metrics(self, req):
        self._record("get_session_metrics", req)
        return pb.GetSessionMetricsResponse(
            session_id=req.session_id,
            cpu=pb.SessionCPUUsageAverage(limit_cores=2, sample_count=3),
        )

    async def get_session_cost(self, req):
        self._record("get_session_cost", req)
        return pb.GetSessionCostResponse(
            cost=pb.SessionCost(
                session_id=req.session_id,
                status=pb.SESSION_COST_STATUS_ACCRUING,
                lines=[
                    pb.SessionCostLine(
                        item=pb.SESSION_COST_ITEM_CPU,
                        quantity="120",
                        unit=pb.SESSION_COST_UNIT_VCPU_SECOND,
                        amount_usd="0.0024",
                    )
                ],
            )
        )

    async def batch_get_session_costs(self, req):
        self._record("batch_get_session_costs", req)
        return pb.BatchGetSessionCostsResponse(
            costs=[
                pb.SessionCost(
                    session_id=req.session_ids[0],
                    status=pb.SESSION_COST_STATUS_FINAL,
                    total_usd="0.5",
                )
            ],
            missing_session_ids=list(req.session_ids[1:]),
        )

    def wait_session(self, req, **kwargs):
        self._record("wait_session", req)
        states = list(self.wait_states)
        unimplemented = self.wait_unimplemented
        endpoint = self.wait_data_plane_endpoint
        credential = self.wait_data_plane_credential
        route_status = self.wait_route_status

        async def gen():
            if unimplemented:
                raise FakeRPCError("UNIMPLEMENTED")
            for state in states:
                resp = pb.WaitSessionResponse(
                    session=session(state),
                    data_plane_endpoint=endpoint,
                    route_status=route_status,
                )
                if credential is not None:
                    resp.credential.CopyFrom(credential)
                yield resp

        return gen()

    async def list_workspace_sandboxes(self, req):
        self._record("list_workspace_sandboxes", req)
        if req.page_token == "next":
            return pb.ListWorkspaceSandboxesResponse(sessions=[session(sid="session-2")])
        return pb.ListWorkspaceSandboxesResponse(sessions=[session()], next_page_token="next")

    async def terminate_session(self, req):
        self._record("terminate_session", req)
        return pb.TerminateSessionResponse(session=session(pb.SESSION_STATE_TERMINATED))

    async def pause_session(self, req):
        self._record("pause_session", req)
        state = pb.SESSION_STATE_PAUSING if getattr(req, "async") else pb.SESSION_STATE_PAUSED
        return pb.PauseSessionResponse(session=session(state))

    async def resume_session(self, req):
        self._record("resume_session", req)
        state = pb.SESSION_STATE_RESUMING if getattr(req, "async") else pb.SESSION_STATE_RUNNING
        return pb.ResumeSessionResponse(session=session(state))

    async def who_am_i(self, req):
        self._record("who_am_i", req)
        return pb.WhoAmIResponse(owner_type="USER", owner_id="user-1")

    async def list_ci_runner_sizes(self, req):
        self._record("list_ci_runner_sizes", req)
        resp = pb.ListCIRunnerSizesResponse(default_runs_on_label="tenki-small-2c-4g")
        resp.sizes.append(pb.CIRunnerSize(runs_on_label="tenki-small-2c-4g", cpu=2, memory=4, usd_per_minute="0.004"))
        return resp

    async def build_template(self, req):
        self._record("build_template", req)
        return template_pb.BuildTemplateResponse(
            build=template_pb.TemplateBuild(
                id="build-1",
                template_id=req.template_id,
                state=template_pb.TEMPLATE_BUILD_STATE_READY,
            )
        )

    async def get_workspace_sandbox_usage(self, req):
        self._record("get_workspace_sandbox_usage", req)
        return pb.GetWorkspaceSandboxUsageResponse(
            limits=[
                pb.WorkspaceSandboxUsageLimit(
                    key="max_concurrent_jobs",
                    label="Active sessions",
                    unit=pb.SANDBOX_USAGE_UNIT_COUNT,
                    current=2,
                    max=10,
                    help_text="live VMs",
                ),
                pb.WorkspaceSandboxUsageLimit(
                    key="max_concurrent_vcpus",
                    label="Concurrent vCPUs",
                    unit=pb.SANDBOX_USAGE_UNIT_COUNT,
                    current=12,
                    max=250,
                ),
                pb.WorkspaceSandboxUsageLimit(
                    key="max_concurrent_memory",
                    label="Concurrent memory",
                    unit=pb.SANDBOX_USAGE_UNIT_BYTES,
                    current=24 * 1024**3,
                    max=500 * 1024**3,
                ),
                pb.WorkspaceSandboxUsageLimit(
                    key="snapshot_storage",
                    label="Snapshot storage",
                    unit=pb.SANDBOX_USAGE_UNIT_BYTES,
                    current=1024,
                    # max unset -> unlimited
                ),
            ]
        )

    async def update_session(self, req):
        self._record("update_session", req)
        return pb.UpdateSessionResponse(session=session())

    async def update_snapshot(self, req):
        self._record("update_snapshot", req)
        return pb.UpdateSnapshotResponse(snapshot=pb.Snapshot(id="snap-1"))

    async def create_snapshot(self, req):
        self._record("create_snapshot", req)
        return pb.CreateSnapshotResponse(snapshot=pb.Snapshot(id="snap-1", session_id=req.session_id))

    async def attach_volume(self, req):
        self._record("attach_volume", req)
        return pb.AttachVolumeResponse()

    async def detach_volume(self, req):
        self._record("detach_volume", req)
        return pb.DetachVolumeResponse()

    def close(self):
        self.closed = True


class FakeAsyncWebSocket:
    def __init__(self, incoming, *, close_exc=None):
        self._incoming = list(incoming)
        self.sent = []
        self.closed = False
        self._close_exc = close_exc  # raised when drained; default = clean close

    async def recv(self):
        if self._incoming:
            return self._incoming.pop(0)
        import websockets

        raise self._close_exc or websockets.exceptions.ConnectionClosedOK(None, None)

    async def send(self, data):
        self.sent.append(bytes(data))

    async def close(self):
        self.closed = True


class _FakeSSHDiscoveryRPC:
    def __init__(self):
        self.calls = []

    async def list_active_ssh_gateways(self, request):
        self.calls.append(request)
        return type("Response", (), {"gateways": []})()


class FakeAsyncDataPlaneRPC(FakeControlRPC):
    """Serves both control-plane and data-plane RPCs (async transport contract)."""

    def __init__(self):
        super().__init__()
        self.files: dict[str, bytes] = {}
        self.run_starts = []
        self.next_exit_code = 0
        self.disk_total_bytes = 0
        self.disk_available_bytes = 0
        self.disk_min_available_bytes = 0
        self.followups: list[str] = []
        self.stdin_data = b""

    def run(self, requests):
        # Yield output immediately without draining stdin (matches the sync base
        # FakeRPC); a stdin-close may never arrive for start()-without-input.
        async def gen():
            first = await requests.__anext__()
            self.run_starts.append(first.start)
            yield pb.RunResponse(started=pb.RunStarted(pid=42, user=first.start.user))
            yield pb.RunResponse(stdout=b"hello\n")
            yield pb.RunResponse(stderr=b"warn\n")
            yield pb.RunResponse(
                exit=pb.RunExit(
                    exit_code=self.next_exit_code,
                    duration_ms=12,
                    reason="exit",
                    disk_total_bytes=self.disk_total_bytes,
                    disk_available_bytes=self.disk_available_bytes,
                    disk_min_available_bytes=self.disk_min_available_bytes,
                )
            )

        return gen()

    async def write_file(self, req):
        self.files[req.path] = bytes(req.content)
        return pb.WriteFileResponse(path=req.path, size_bytes=len(req.content))

    async def read_file(self, req):
        return pb.ReadFileResponse(path=req.path, content=self.files[req.path])

    def read_file_stream(self, req):
        data = self.files[req.path]

        async def gen():
            yield pb.ReadFileStreamResponse(data=data[:1])
            yield pb.ReadFileStreamResponse(data=data[1:], eof=True, total_size=len(data))

        return gen()

    async def write_file_stream(self, requests):
        path = None
        buf = b""
        async for frame in requests:
            kind = frame.WhichOneof("payload")
            if kind == "start":
                path = frame.start.path
            elif kind == "data":
                buf += bytes(frame.data)
        if path is not None:
            self.files[path] = buf
        return pb.WriteFileStreamResponse(path=path or "", bytes_written=len(buf))

    async def stat(self, req):
        if req.path not in self.files:
            return pb.StatResponse(exists=False)
        return pb.StatResponse(exists=True, size=len(self.files[req.path]), mode=0o644, is_dir=False)

    async def mkdir(self, req):
        return pb.MkdirResponse()

    async def remove(self, req):
        return pb.RemoveResponse()

    async def list(self, req):
        return pb.ListResponse(entries=[pb.ListEntry(name="a.txt", size=3, mode=0o644)])


class _FakeStub:
    def __init__(self):
        self.calls = []

    async def CreateSession(self, request, metadata=None, timeout=None):
        self.calls.append(("CreateSession", metadata, timeout))
        return pb.CreateSessionResponse()

    def WaitSession(self, request, metadata=None, timeout=None):
        self.calls.append(("WaitSession", metadata, timeout))

        async def gen():
            yield pb.WaitSessionResponse()

        return gen()


class _FakeAio(grpc.aio.AioRpcError):
    def __init__(self, code, details=""):
        self._c = code
        self._details = details

    def code(self):
        return self._c

    def details(self):
        return self._details


class FakeCiRunnerSizesRPC:
    def __init__(self) -> None:
        self.request = None

    def list_ci_runner_sizes(self, req):
        self.request = req
        resp = pb.ListCIRunnerSizesResponse(default_runs_on_label="tenki-small-2c-4g")
        resp.sizes.append(pb.CIRunnerSize(runs_on_label="tenki-small-2c-4g", cpu=2, memory=4, usd_per_minute="0.004"))
        resp.sizes.append(pb.CIRunnerSize(runs_on_label="tenki-medium-4c-8g", cpu=4, memory=8))
        return resp


class FakeClientRPCError(Exception):
    def __init__(self, code_name: str):
        super().__init__(code_name)
        self._code_name = code_name

    def code(self):
        return type("Code", (), {"name": self._code_name})()


class FakeDetailedRPCError(FakeClientRPCError):
    def __init__(self, code_name: str, details: str):
        super().__init__(code_name)
        self._details = details

    def details(self):
        return self._details


class FakeRuntimeError(Exception):
    def __init__(self, status: bytes):
        super().__init__("template runtime failed")
        self._status = status

    def code(self):
        return type("Code", (), {"name": "FAILED_PRECONDITION"})()

    def details(self):
        return "template runtime failed"

    def trailing_metadata(self):
        return (("grpc-status-details-bin", self._status),)


class FakeDataPlaneCredential:
    stopped = False

    def stop(self):
        self.stopped = True


class FakeClientDataPlaneRPC:
    closed = False

    def close(self):
        self.closed = True


def _prime_data_plane(sandbox):
    credential = FakeDataPlaneCredential()
    rpc = FakeClientDataPlaneRPC()
    sandbox._data_plane_credentials = credential
    sandbox._data_plane_rpc = rpc
    sandbox._data_plane_verified = True
    return credential, rpc


class FakeClientRPC:
    def __init__(self):
        self.requests = {
            "create_session": [],
            "get_session": [],
            "wait_session": [],
            "terminate_session": [],
            "pause_session": [],
            "resume_session": [],
            "attach_volume": [],
            "detach_volume": [],
            "list_workspace_sandboxes": [],
        }
        self.get_states = [pb.SESSION_STATE_RUNNING]
        self.wait_states = [pb.SESSION_STATE_RUNNING]
        self.wait_unimplemented = False
        self.wait_data_plane_endpoint = ""
        self.wait_data_plane_credential = None
        self.wait_route_status = pb.DATA_PLANE_ROUTE_STATUS_UNSPECIFIED

    def create_session(self, req):
        self.requests["create_session"].append(req)
        return pb.CreateSessionResponse(session=client_session(pb.SESSION_STATE_CREATING))

    def get_session(self, req):
        self.requests["get_session"].append(req)
        state = self.get_states.pop(0) if self.get_states else pb.SESSION_STATE_RUNNING
        return pb.GetSessionResponse(session=client_session(state))

    def list_workspace_sandboxes(self, req):
        self.requests["list_workspace_sandboxes"].append(req)
        if req.page_token == "next":
            return pb.ListWorkspaceSandboxesResponse(sessions=[client_session(sid="session-2")])
        return pb.ListWorkspaceSandboxesResponse(sessions=[client_session()], next_page_token="next")

    def wait_session(self, req, **kwargs):
        self.requests["wait_session"].append(req)
        if self.wait_unimplemented:
            raise FakeClientRPCError("UNIMPLEMENTED")
        for state in self.wait_states:
            yield pb.WaitSessionResponse(
                session=client_session(state),
                data_plane_endpoint=(
                    self.wait_data_plane_endpoint if state == pb.SESSION_STATE_RUNNING else ""
                ),
                credential=(self.wait_data_plane_credential if state == pb.SESSION_STATE_RUNNING else None),
                route_status=(
                    self.wait_route_status
                    if state == pb.SESSION_STATE_RUNNING
                    else pb.DATA_PLANE_ROUTE_STATUS_UNSPECIFIED
                ),
            )

    def terminate_session(self, req):
        self.requests["terminate_session"].append(req)
        return pb.TerminateSessionResponse(session=client_session(pb.SESSION_STATE_TERMINATED))

    def pause_session(self, req):
        self.requests["pause_session"].append(req)
        state = pb.SESSION_STATE_PAUSING if getattr(req, "async") else pb.SESSION_STATE_PAUSED
        return pb.PauseSessionResponse(session=client_session(state))

    def resume_session(self, req):
        self.requests["resume_session"].append(req)
        state = pb.SESSION_STATE_RESUMING if getattr(req, "async") else pb.SESSION_STATE_RUNNING
        return pb.ResumeSessionResponse(session=client_session(state))

    def attach_volume(self, req):
        self.requests["attach_volume"].append(req)
        return pb.AttachVolumeResponse()

    def detach_volume(self, req):
        self.requests["detach_volume"].append(req)
        return pb.DetachVolumeResponse()


def _rpc_with_create_warning(rpc):
    original_create = rpc.create_session

    def create_session(req):
        response = original_create(req)
        response.warnings.add(
            code=pb.SANDBOX_WARNING_CODE_STICKY_OVERRIDES_MAX_DURATION,
            message="sticky overrides max_duration",
        )
        return response

    rpc.create_session = create_session
    return rpc


def client_session(state=pb.SESSION_STATE_RUNNING, sid="session-1"):
    return pb.SandboxSession(
        id=sid,
        state=state,
        owner_type="SERVICE",
        owner_id="self",
        name="test",
        workspace_id="ws-1",
        inbound_enabled=True,
        outbound_enabled=True,
    )


def _closable(rpc):
    rpc.closed = False

    def close():
        rpc.closed = True

    rpc.close = close
    return rpc


class _RoutingSandbox:
    id = "sess-1"
    _client = None

    def _renew_data_plane(self) -> str:
        return ""


class _FakeClient:
    def __init__(self, rpc) -> None:
        self._rpc = rpc


class _FakeRpc(grpc.RpcError):
    def __init__(self, code, details=""):
        super().__init__()
        self._code = code
        self._details = details

    def code(self):
        return self._code

    def details(self):
        return self._details


class _FakeEnvelope:
    def __init__(self, response):
        self.response = response


class FakeDialRPC:
    """Minimal RPC that returns a canned iterator for dial()."""

    def __init__(self, frames):
        self._frames = frames
        self.requests = []

    def dial(self, request_iter, timeout=None):
        # Consume request_iter in background so the generator doesn't block
        t = threading.Thread(target=lambda: list(request_iter), daemon=True)
        t.start()
        return iter(self._frames)


class _FakeRPCError(Exception):
    def __init__(self, code_name: str, message: str, details=()):
        super().__init__(message)
        self._code_name = code_name
        self._message = message
        status = _grpc_status_message_class()(message=message, details=list(details))
        self._status = status.SerializeToString()

    def code(self):
        return type("Code", (), {"name": self._code_name})()

    def details(self):
        return self._message

    def trailing_metadata(self):
        return (("grpc-status-details-bin", self._status),)


class FakeListIncludeTerminatedRPC:
    def __init__(self):
        self.list_req = None

    def list_workspace_sandboxes(self, req):
        self.list_req = req
        return pb.ListWorkspaceSandboxesResponse(sessions=[])


class _FakeSandbox:
    id = "sess-1"
    _client = None


class FakeProcessRPC:
    def __init__(self):
        self.files = {}
        self.run_starts = []
        self.next_exit_code = 0
        self.preview_create_requests = []
        self.expose_requests = []

    def create_session(self, req):
        return pb.CreateSessionResponse(session=process_session())

    def terminate_session(self, req):
        return pb.TerminateSessionResponse(session=process_session(pb.SESSION_STATE_TERMINATED))

    def run(self, requests):
        first = next(requests)
        self.run_starts.append(first.start)
        yield pb.RunResponse(started=pb.RunStarted(pid=42, user=first.start.user))
        yield pb.RunResponse(stdout=b"hello\n")
        yield pb.RunResponse(stderr=b"warn\n")
        yield pb.RunResponse(exit=pb.RunExit(exit_code=self.next_exit_code, duration_ms=12, reason="exit"))

    def write_file(self, req):
        self.files[req.path] = bytes(req.content)
        return pb.WriteFileResponse(path=req.path, size_bytes=len(req.content))

    def read_file(self, req):
        return pb.ReadFileResponse(path=req.path, content=self.files[req.path])

    def write_file_stream(self, requests):
        path = None
        buf = b""
        for frame in requests:
            kind = frame.WhichOneof("payload")
            if kind == "start":
                path = frame.start.path
            elif kind == "data":
                buf += bytes(frame.data)
        if path is not None:
            self.files[path] = buf
        return pb.WriteFileStreamResponse(path=path or "", bytes_written=len(buf))

    def read_file_stream(self, req):
        data = self.files[req.path]
        yield pb.ReadFileStreamResponse(data=data[:1])
        yield pb.ReadFileStreamResponse(data=data[1:], eof=True, total_size=len(data))

    def stat(self, req):
        if req.path not in self.files:
            return pb.StatResponse(exists=False)
        return pb.StatResponse(exists=True, size=len(self.files[req.path]), mode=0o644, is_dir=False)

    def list(self, req):
        return pb.ListResponse(entries=[pb.ListEntry(name="a.txt", size=3, mode=0o644)])

    def create_preview_url(self, req):
        self.preview_create_requests.append(req)
        return pb.CreatePreviewUrlResponse(
            preview_url=pb.PreviewUrl(
                id="prev-1",
                workspace_id=req.workspace_id,
                owner_id="owner-1",
                slug=req.slug,
                token="tok",
                preview_url=f"https://{req.slug}.sandbox.tenki.test",
            )
        )

    def expose_port(self, req):
        self.expose_requests.append(req)
        return pb.ExposePortResponse(
            port=req.port, preview_url=f"https://{req.slug}.sandbox.tenki.test", slug=req.slug
        )

    def list_exposed_ports(self, req):
        return pb.ListExposedPortsResponse(
            ports=[
                pb.PortExposure(
                    port=8080,
                    preview_url="https://tok.ws.us.sandbox.tenki.test",
                    wildcard=True,
                    wildcard_status=pb.WildcardStatus.WILDCARD_STATUS_READY,
                ),
                pb.PortExposure(port=9090, preview_url="https://flat.sandbox.tenki.test"),
            ]
        )


def process_session(state=pb.SESSION_STATE_RUNNING):
    return pb.SandboxSession(
        id="session-1",
        state=state,
        owner_type="SERVICE",
        owner_id="self",
        name="test",
        workspace_id="ws-1",
    )


class FakeRegistryRPC:
    def __init__(self):
        self.called = {}
        self.last_req = {}

    def _record(self, name, req):
        self.called[name] = True
        self.last_req[name] = req

    def list_registry_images(self, req):
        self._record("list_registry_images", req)
        return registry_pb.ListRegistryImagesResponse(images=[_proto_summary()])

    def get_registry_image(self, req):
        self._record("get_registry_image", req)
        return registry_pb.GetRegistryImageResponse(detail=_proto_detail())

    def resolve_registry_ref(self, req):
        self._record("resolve_registry_ref", req)
        return registry_pb.ResolveRegistryRefResponse(
            resolved=registry_pb.ResolvedRegistryRef(
                image_id=_ART_UUID,
                owning_workspace_id=_WS_UUID,
                owning_workspace_slug="acme",
                image_name="my-art",
                kind=registry_pb.REGISTRY_IMAGE_KIND_SNAPSHOT,
                visibility=registry_pb.REGISTRY_VISIBILITY_PRIVATE,
            )
        )

    def publish_registry_image(self, req):
        self._record("publish_registry_image", req)
        return registry_pb.PublishRegistryImageResponse(image=_proto_art(), snapshot_id=_SNAP_UUID)

    def set_registry_image_visibility(self, req):
        self._record("set_registry_image_visibility", req)
        return registry_pb.SetRegistryImageVisibilityResponse(image=_proto_art())

    def delete_registry_image(self, req):
        self._record("delete_registry_image", req)
        return registry_pb.DeleteRegistryImageResponse(image=_proto_art())

    def delete_registry_image_version(self, req):
        self._record("delete_registry_image_version", req)
        return registry_pb.DeleteRegistryImageVersionResponse(
            image_id=_ART_UUID,
            snapshot_id=_SNAP_UUID,
        )

    def share_image(self, req):
        self._record("share_image", req)
        return registry_pb.ShareImageResponse(
            image=_proto_image(),
            current_snapshot_id=_SNAP_UUID,
            digest_ref="acme/my-art@" + _SNAP_UUID,
            grant=_proto_grant(),
        )

    def revoke_registry_share_grant(self, req):
        self._record("revoke_registry_share_grant", req)
        return registry_pb.RevokeRegistryShareGrantResponse(grant=_proto_grant())

    def list_registry_share_grants(self, req):
        self._record("list_registry_share_grants", req)
        return registry_pb.ListRegistryShareGrantsResponse(grants=[_proto_grant()])

    def unshare_registry_image(self, req):
        self._record("unshare_registry_image", req)
        return registry_pb.UnshareRegistryImageResponse(image=_proto_art())


class RegistryFakeCode:
    def __init__(self, name):
        self.name = name


class RegistryFakeRpcError(Exception):
    def __init__(self, code, details):
        super().__init__(details)
        self._code = RegistryFakeCode(code)
        self._details = details

    def code(self):
        return self._code

    def details(self):
        return self._details


class _MockGetVolumeResp:
    def __init__(self, volume, active_attachments=None):
        self.volume = volume
        self.active_attachments = active_attachments or []


class FakeResourcesErrorsRPC:
    get_volume_resp = None

    def get_volume(self, req):
        if self.get_volume_resp is not None:
            return self.get_volume_resp
        return _MockGetVolumeResp(
            volume=pb.Volume(
                id=req.volume_id,
                workspace_id="ws-1",
                name="vol",
                size_bytes=GiB,
                state=pb.VOLUME_STATE_AVAILABLE,
            )
        )

    def delete_volume(self, req):
        pass

    def create_volume(self, req):
        self.volume_create_request = req
        return pb.CreateVolumeResponse(
            volume=pb.Volume(
                id="vol-1",
                workspace_id=req.workspace_id,
                name=req.name,
                size_bytes=req.size_bytes,
                state=pb.VOLUME_STATE_AVAILABLE,
            )
        )

    def create_snapshot(self, req):
        self.snapshot_create_request = req
        return pb.CreateSnapshotResponse(
            snapshot=pb.Snapshot(
                id="snap-1",
                session_id=req.session_id,
                name=req.name,
                state=pb.SNAPSHOT_STATE_READY,
                workspace_id="ws-1",
            )
        )

    def create_template(self, req):
        self.template_create_request = req
        return template_pb.CreateTemplateResponse(
            template=template_pb.Template(
                id="tpl-1",
                workspace_id=req.workspace_id,
                owner_type="workspace",
                owner_id=req.workspace_id,
                name=req.name,
                setup_script=req.setup_script,
                resources=req.resources,
            )
        )

    def build_template(self, req):
        self.template_build_request = req
        return template_pb.BuildTemplateResponse(
            build=template_pb.TemplateBuild(
                id="build-1",
                template_id=req.template_id,
                state=template_pb.TEMPLATE_BUILD_STATE_READY,
            )
        )


class ResourcesErrorsFakeCode:
    def __init__(self, name):
        self.name = name


class ResourcesErrorsFakeRpcError(Exception):
    def __init__(self, code, details):
        super().__init__(details)
        self._code = ResourcesErrorsFakeCode(code)
        self._details = details

    def code(self):
        return self._code

    def details(self):
        return self._details


class FakeSandboxUpdateRPC:
    def __init__(self):
        self.update_request = None
        self.ssh_keys_request = None
        self.update_warnings = []

    def create_session(self, req):
        return pb.CreateSessionResponse(session=_make_session())

    def get_session(self, req):
        return pb.GetSessionResponse(session=_make_session())

    def update_session(self, req):
        self.update_request = req
        response = pb.UpdateSessionResponse(session=_make_session(name=req.name or "my-box"))
        for code, message in self.update_warnings:
            response.warnings.add(code=code, message=message)
        return response

    def update_ssh_authorized_keys(self, req):
        self.ssh_keys_request = req
        return pb.UpdateSSHAuthorizedKeysResponse()


class FakeSnapshotsExtrasRPC:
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
        return pb.GetSnapshotDownloadURLResponse(url="https://example.test/raw-image", expires_at=expires_at)


class FakeClock:
    def __init__(self):
        self.now = 0.0
        self.sleeps = []

    def monotonic(self):
        return self.now

    def sleep(self, seconds):
        self.sleeps.append(seconds)
        self.now += seconds


class FakeGateway:
    def __init__(self, *, gateway_id="gw-1", region="us-east", healthy=True, ws_bridge_endpoint=""):
        self.gateway_id = gateway_id
        self.region = region
        self.healthy = healthy
        self.ws_bridge_endpoint = ws_bridge_endpoint


class FakeListResp:
    def __init__(self, gateways):
        self.gateways = gateways


class FakeSSHDiscoveryRPC:
    def __init__(self, resp=None, raises=None):
        self._resp = resp
        self._raises = raises
        self.calls = []

    def list_active_ssh_gateways(self, req):
        self.calls.append(req)
        if self._raises:
            raise self._raises
        return self._resp


class FakeWS:
    def __init__(self, frames=None):
        self._frames = list(frames or [])
        self.sent = []
        self.closed = False

    def recv_data(self):
        if not self._frames:
            raise EOFError("no more data")
        return self._frames.pop(0)

    def send_binary(self, data):
        self.sent.append(data)

    def close(self):
        self.closed = True


class FakeSSHSessionRPC:
    def __init__(self):
        self.requests = {
            "create_session": [],
            "get_session": [],
            "terminate_session": [],
        }
        self.issue_ssh_cert_resp = None
        self.list_gateways_resp = None

    def create_session(self, req):
        self.requests["create_session"].append(req)
        return pb.CreateSessionResponse(session=_session())

    def get_session(self, req):
        self.requests["get_session"].append(req)
        return pb.GetSessionResponse(session=_session())

    def terminate_session(self, req):
        self.requests["terminate_session"].append(req)
        return pb.TerminateSessionResponse(session=_session(pb.SESSION_STATE_TERMINATED))

    def issue_ssh_cert(self, req):
        return self.issue_ssh_cert_resp

    def list_active_ssh_gateways(self, req):
        if self.list_gateways_resp is None:
            return FakeListResp([])
        return self.list_gateways_resp


class FakeTemplates:
    def __init__(self) -> None:
        self.spec = None

    def create(self, *, spec, **_kwargs):
        self.spec = spec
        return SimpleNamespace(name="node-api", spec_hash="sha256:test")

    def build(self, *_args, **_kwargs):
        image = SimpleNamespace(ref="acme/node-api", digest_ref="acme/node-api@sha256:test")
        return SimpleNamespace(image=image)


class FakeSandbox:
    def __init__(self, metadata: dict[str, str] | None = None) -> None:
        self.exec_args = None
        self.closed = False
        self.info = SimpleNamespace(runtime_state="READY", metadata=metadata or {})

    def exec(self, *args):
        self.exec_args = args
        return SimpleNamespace(stdout_text="ready\n")

    def refresh(self):
        return self.info

    def close(self) -> None:
        self.closed = True


class FakeClient:
    def __init__(self, metadata: dict[str, str] | None = None) -> None:
        self.templates = FakeTemplates()
        self.sandbox = FakeSandbox(metadata)
        self.create_kwargs = None

    def create(self, **kwargs):
        self.create_kwargs = kwargs
        return self.sandbox


class FakeTemplatesRPC:
    def __init__(self, build_states=None, create_error=None, warnings=()):
        self.requests = []
        self.build_states = list(build_states or [])
        self.create_error = create_error
        self.warnings = list(warnings)

    def create_template(self, req):
        self.requests.append(("create_template", req))
        if self.create_error is not None:
            raise self.create_error
        return template_pb.CreateTemplateResponse(
            template=_template_proto(req.builder_spec if req.HasField("builder_spec") else None),
            warnings=self.warnings,
        )

    def update_template(self, req):
        self.requests.append(("update_template", req))
        return template_pb.UpdateTemplateResponse(
            template=_template_proto(req.builder_spec if req.HasField("builder_spec") else None),
            warnings=self.warnings,
        )

    def get_template(self, req):
        self.requests.append(("get_template", req))
        return template_pb.GetTemplateResponse(template=_template_proto())

    def delete_template(self, req):
        self.requests.append(("delete_template", req))
        return template_pb.DeleteTemplateResponse(template=_template_proto())

    def build_template(self, req):
        self.requests.append(("build_template", req))
        return template_pb.BuildTemplateResponse(
            build=_build_proto(template_pb.TEMPLATE_BUILD_STATE_PENDING),
            warnings=self.warnings,
        )

    def get_template_build(self, req):
        self.requests.append(("get_template_build", req))
        return template_pb.GetTemplateBuildResponse(build=self.build_states.pop(0))

    def list_active_template_builds(self, req):
        self.requests.append(("list_active_template_builds", req))
        return template_pb.ListActiveTemplateBuildsResponse(
            builds=[
                _build_proto(template_pb.TEMPLATE_BUILD_STATE_BUILDING),
                _build_proto(template_pb.TEMPLATE_BUILD_STATE_PENDING),
            ]
        )

    def cancel_template_build(self, req):
        self.requests.append(("cancel_template_build", req))
        return template_pb.CancelTemplateBuildResponse(
            build=_build_proto(template_pb.TEMPLATE_BUILD_STATE_FAILED, failure="BUILD_CANCELLED")
        )


class FakeTunnelRPC:
    def __init__(self, frames):
        self._frames = frames

    def host_port_tunnel(self, request_iter):
        # drain in background
        threading.Thread(target=lambda: list(request_iter), daemon=True).start()
        return iter(self._frames)


class FakeVolumesWaitRPC:
    def __init__(self, states):
        self._states = iter(states)

    def get_volume(self, req):
        state = next(self._states)
        return pb.GetVolumeResponse(volume=_vol(state=state))


class FakeWhoAmIRPC:
    def __init__(self, resp: pb.WhoAmIResponse):
        self._resp = resp
        self.called = False

    def who_am_i(self, req):
        self.called = True
        return self._resp


_ART_UUID = "11111111-1111-1111-1111-111111111111"


_WS_UUID = "22222222-2222-2222-2222-222222222222"


_GRANT_UUID = "44444444-4444-4444-4444-444444444444"


_SNAP_UUID = "55555555-5555-5555-5555-555555555555"


_TGT_WS_UUID = "66666666-6666-6666-6666-666666666666"


def _proto_art(**kwargs) -> registry_pb.RegistryImage:
    defaults = dict(
        id=_ART_UUID,
        workspace_id=_WS_UUID,
        workspace_slug="acme",
        name="my-art",
        kind=registry_pb.REGISTRY_IMAGE_KIND_SNAPSHOT,
        visibility=registry_pb.REGISTRY_VISIBILITY_PRIVATE,
    )
    defaults.update(kwargs)
    return registry_pb.RegistryImage(**defaults)


def _proto_image(**kwargs) -> registry_pb.RegistryImage:
    defaults = dict(
        id=_ART_UUID,
        workspace_id=_WS_UUID,
        workspace_slug="acme",
        name="my-art",
        kind=registry_pb.REGISTRY_IMAGE_KIND_SNAPSHOT,
        visibility=registry_pb.REGISTRY_VISIBILITY_SHARED,
    )
    defaults.update(kwargs)
    return registry_pb.RegistryImage(**defaults)


def _proto_summary(**kwargs) -> registry_pb.RegistryImageSummary:
    defaults = dict(
        id=_ART_UUID,
        workspace_id=_WS_UUID,
        workspace_slug="acme",
        name="my-art",
        kind=registry_pb.REGISTRY_IMAGE_KIND_SNAPSHOT,
        visibility=registry_pb.REGISTRY_VISIBILITY_PRIVATE,
    )
    defaults.update(kwargs)
    return registry_pb.RegistryImageSummary(**defaults)


def _proto_detail(**kwargs) -> registry_pb.RegistryImageDetail:
    art = _proto_art()
    return registry_pb.RegistryImageDetail(image=art, **kwargs)


def _proto_grant(**kwargs) -> registry_pb.RegistryShareGrant:
    defaults = dict(
        id=_GRANT_UUID,
        image_id=_ART_UUID,
        owner_workspace_id=_WS_UUID,
        target_workspace_id=_TGT_WS_UUID,
        current_snapshot_id=_SNAP_UUID,
    )
    defaults.update(kwargs)
    return registry_pb.RegistryShareGrant(**defaults)


def _make_session(**kwargs) -> pb.SandboxSession:
    defaults = dict(id="sess-1", name="my-box", state=pb.SESSION_STATE_RUNNING)
    defaults.update(kwargs)
    return pb.SandboxSession(**defaults)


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


def _session(state=pb.SESSION_STATE_RUNNING):
    return pb.SandboxSession(
        id="session-1",
        state=state,
        owner_type="SERVICE",
        owner_id="self",
        name="test",
        workspace_id="ws-1",
    )


TEMPLATE_ID = "0190a5a0-0000-7000-8000-00000000000a"
BUILD_ID = "0190a5a0-0000-7000-8000-00000000000b"
DIGEST = "sha256:" + "a" * 64


def _template_proto(spec_proto=None):
    proto = template_pb.Template(
        id=TEMPLATE_ID, workspace_id="0190a5a0-0000-7000-8000-000000000001", name="node-api"
    )
    if spec_proto is not None:
        proto.builder_spec.CopyFrom(spec_proto)
        proto.spec_hash = DIGEST
        proto.definition_mode = template_pb.TEMPLATE_DEFINITION_MODE_TYPED
    return proto


def _build_proto(state, events=(), with_image=False, failure=None):
    proto = template_pb.TemplateBuild(id=BUILD_ID, template_id=TEMPLATE_ID, state=state)
    for i, data in enumerate(events):
        event = proto.events.add()
        event.log.phase = "execute"
        event.log.stream = template_pb.TEMPLATE_BUILD_LOG_STREAM_STDOUT
        event.log.data = data
        event.log.step.index = i
    if with_image:
        proto.image.CopyFrom(
            registry_pb.RegistryImage(
                id="0190a5a0-0000-7000-8000-000000000003",
                workspace_id="0190a5a0-0000-7000-8000-000000000001",
                workspace_slug="acme",
                name="node-api",
            )
        )
        proto.image_digest = DIGEST
        proto.image_digest_ref = f"acme/node-api@{DIGEST}"
        proto.spec_hash = DIGEST
    if failure is not None:
        proto.failure.code = failure
        proto.failure.message = "step failed"
    return proto


def _vol(state=pb.VOLUME_STATE_AVAILABLE) -> pb.Volume:
    return pb.Volume(id="vol-1", workspace_id="ws-1", name="cache", size_bytes=1024, state=state)
