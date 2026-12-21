from __future__ import annotations

import asyncio
import time
from types import SimpleNamespace

import pytest
from _fakes import FakeControlRPC, FakeRPCError, _MockGetVolumeResp
from _fakes import FakeResourcesErrorsRPC as FakeRPC
from _fakes import ResourcesErrorsFakeRpcError as FakeRpcError
from _parity import PARITY_VECTORS
from hypothesis import given
from hypothesis import strategies as st

import tenki_sandbox
from tenki_sandbox import (
    AsyncClient,
    Client,
    GiB,
    InvalidArgumentError,
    InvalidResourceConfigError,
    PermissionDeniedError,
    QuotaExceededError,
    SandboxError,
    SnapshotFailedError,
    SnapshotNotDurableError,
    SnapshotNotFoundError,
    SnapshotWaitTimeoutError,
    UnauthorizedError,
    UnavailableError,
    VolumeAttachment,
    VolumeNotFoundError,
)
from tenki_sandbox._convert import template_build
from tenki_sandbox._pb import pb, template_pb
from tenki_sandbox._transport import _ConnectError
from tenki_sandbox.errors import (
    GitOperationFailedError,
    BaseImageUnavailableError,
    InvalidStateError,
    RegistryCredentialNotFoundError,
    RegistryCredentialRoleUnavailableError,
    SessionNotFoundError,
    SessionTerminatedError,
    StorageConnectionDisabledError,
    StorageConnectionNotFoundError,
    StorageMountAttachCancelledError,
    StorageMountNotFoundError,
    VolumeSyncPendingError,
    is_session_terminated_reason,
    map_rpc_error,
    session_termination_cause,
)


def test_volume_snapshot_template_resource_namespaces():
    rpc = FakeRPC()
    client = Client(rpc=rpc)

    volume = client.volumes.create(workspace_id="ws-1", name="cache", size_bytes=10 * GiB)
    assert volume.name == "cache"
    assert rpc.volume_create_request.size_bytes == 10 * GiB

    snapshot = client.snapshots.create("session-1", name="after-setup")
    assert snapshot.name == "after-setup"

    client.snapshots.create_async("session-1")
    assert getattr(rpc.snapshot_create_request, "async") is True

    template = client.templates.create(
        workspace_id="ws-1", name="python", setup_script="uv sync", cpu_cores=4
    )
    assert template.name == "python"
    assert rpc.template_create_request.resources.cpu_cores == 4

    build_env = {"NODE_ENV": "production"}
    build_secrets = {"GIT_TOKEN": "token", "NPM_TOKEN": "npm"}
    build = client.templates.build(template.id, build_env=build_env, build_secrets=build_secrets)
    build_env["NODE_ENV"] = "mutated"
    build_secrets["GIT_TOKEN"] = "mutated"
    assert build.state == "READY"
    assert dict(rpc.template_build_request.build_env) == {"NODE_ENV": "production"}
    assert dict(rpc.template_build_request.build_secrets) == {
        "GIT_TOKEN": "token",
        "NPM_TOKEN": "npm",
    }


def test_template_build_ignores_unknown_events_and_preserves_unspecified_progress():
    converted = template_build(
        template_pb.TemplateBuild(
            events=[
                template_pb.TemplateBuildEvent(),
                template_pb.TemplateBuildEvent(progress=template_pb.TemplateBuildProgressEvent()),
            ]
        )
    )

    assert converted is not None
    assert len(converted.events) == 1
    assert converted.events[0].state == "unspecified"


def test_template_build_preserves_build_secret_key_provenance():
    converted = template_build(
        template_pb.TemplateBuild(
            provenance=template_pb.TemplateBuildProvenance(build_secret_keys=["GIT_TOKEN", "NPM_TOKEN"])
        )
    )

    assert converted is not None
    assert converted.provenance is not None
    assert converted.provenance.build_secret_keys == ("GIT_TOKEN", "NPM_TOKEN")


def test_template_build_carries_users():
    converted = template_build(
        template_pb.TemplateBuild(
            provenance=template_pb.TemplateBuildProvenance(default_user="user"),
            failure=template_pb.TemplateBuildFailure(
                code="BUILD_STEP_FAILED",
                step=template_pb.TemplateBuildStepReference(kind="run", label="Step 1", user="root"),
            ),
        )
    )

    assert converted.provenance.default_user == "user"
    assert converted.failure.step.user == "root"
    plain = template_build(template_pb.TemplateBuild(provenance=template_pb.TemplateBuildProvenance()))
    assert plain.provenance.default_user is None


def test_template_create_rejects_invalid_resources():
    client = Client(rpc=FakeRPC())

    client.templates.create(workspace_id="ws-1", name="python", cpu_cores=2, memory_mb=4096)

    with pytest.raises(InvalidResourceConfigError, match="cpu_cores must be between 1 and 128"):
        client.templates.create(workspace_id="ws-1", name="python", cpu_cores=129)

    with pytest.raises(InvalidResourceConfigError, match="cpu_cores must be between 1 and 128"):
        client.templates.create(workspace_id="ws-1", name="python", cpu_cores=False)

    with pytest.raises(InvalidResourceConfigError, match="memory_mb must be aligned to 2 MiB"):
        client.templates.create(workspace_id="ws-1", name="python", memory_mb=8089)

    with pytest.raises(InvalidResourceConfigError, match="memory_mb must be between 512 and 524288"):
        client.templates.create(workspace_id="ws-1", name="python", memory_mb=128)

    with pytest.raises(InvalidResourceConfigError, match="memory_mb must be between 512 and 524288"):
        client.templates.create(workspace_id="ws-1", name="python", memory_mb=False)

    with pytest.raises(InvalidResourceConfigError, match="disk_size_gb must be between 5 and 100"):
        client.templates.create(workspace_id="ws-1", name="python", disk_size_gb=4)

    with pytest.raises(InvalidResourceConfigError, match="disk_size_gb must be between 5 and 100"):
        client.templates.create(workspace_id="ws-1", name="python", disk_size_gb=False)


def test_rpc_error_mapping_uses_grpc_code_names():
    assert isinstance(map_rpc_error(FakeRpcError("PERMISSION_DENIED", "nope")), PermissionDeniedError)
    assert isinstance(map_rpc_error(FakeRpcError("RESOURCE_EXHAUSTED", "quota exceeded")), QuotaExceededError)


def test_missing_storage_connection_or_mount_is_not_a_missing_session():
    connection = map_rpc_error(FakeRpcError("NOT_FOUND", "storage connection not found"))
    assert isinstance(connection, StorageConnectionNotFoundError)
    assert not isinstance(connection, SessionNotFoundError)
    assert isinstance(
        map_rpc_error(FakeRpcError("NOT_FOUND", "storage mount not found")), StorageMountNotFoundError
    )
    assert isinstance(map_rpc_error(FakeRpcError("NOT_FOUND", "session not found")), SessionNotFoundError)


def test_registry_credential_errors_have_their_own_classes():
    missing = map_rpc_error(FakeRpcError("NOT_FOUND", "registry credential not found"))
    assert isinstance(missing, RegistryCredentialNotFoundError)
    assert not isinstance(missing, SessionNotFoundError)
    role = map_rpc_error(
        FakeRpcError(
            "FAILED_PRECONDITION",
            "AWS role registry credentials are not available; use AWS access keys instead",
        )
    )
    assert isinstance(role, RegistryCredentialRoleUnavailableError)
    assert not isinstance(role, InvalidStateError)


def test_attach_cancelled_by_the_callers_own_detach_has_its_own_error():
    cancelled = map_rpc_error(FakeRpcError("ABORTED", "storage mount attach was cancelled by a detach"))
    assert isinstance(cancelled, StorageMountAttachCancelledError)
    assert not isinstance(cancelled, InvalidStateError)
    assert not isinstance(
        map_rpc_error(FakeRpcError("ABORTED", "read ECONNRESET")), StorageMountAttachCancelledError
    )
    assert tenki_sandbox.StorageMountAttachCancelledError is StorageMountAttachCancelledError


@pytest.mark.parametrize(
    ("make_error", "want", "want_retryable"),
    [
        (lambda: FakeRpcError("INVALID_ARGUMENT", "invalid session id"), InvalidArgumentError, False),
        (lambda: _ConnectError("invalid_argument", "invalid session id"), InvalidArgumentError, False),
        (
            lambda: FakeRpcError("UNAVAILABLE", "paused source is still being torn down, retry shortly"),
            UnavailableError,
            True,
        ),
        (lambda: _ConnectError("unavailable", "edge unreachable"), UnavailableError, True),
    ],
)
def test_invalid_argument_and_unavailable_map_to_typed_errors(make_error, want, want_retryable):
    err = make_error()
    mapped = map_rpc_error(err)

    assert type(mapped) is want
    assert isinstance(mapped, SandboxError)
    assert mapped.retryable is want_retryable
    assert str(mapped) == err.details()


def test_invalid_argument_error_is_also_a_value_error():
    assert isinstance(InvalidArgumentError("bad"), ValueError)


@pytest.mark.parametrize(
    "make_error",
    [
        lambda: FakeRpcError(
            "INVALID_ARGUMENT",
            "protocol error: incomplete envelope: http2: server sent GOAWAY and closed the connection",
        ),
        lambda: _ConnectError("invalid_argument", "protocol error: incomplete envelope: unexpected EOF"),
    ],
)
def test_invalid_argument_protocol_error_stays_a_plain_sandbox_error(make_error):
    err = make_error()
    mapped = map_rpc_error(err)

    assert type(mapped) is SandboxError
    assert mapped.retryable is False
    assert str(mapped) == err.details()


@pytest.mark.parametrize(
    ("reason", "want_terminated", "want_cause"),
    [
        ("", False, ""),
        ("capability_unavailable: foo", False, ""),
        ("session_terminated", True, ""),
        ("session_terminated:guest_agent_liveness", True, "guest_agent_liveness"),
        ("session_terminated:guest_agent_liveness: silent for 2m0s", True, "guest_agent_liveness"),
        ("session_terminated:guest_shutdown: powered off", True, "guest_shutdown"),
    ],
)
def test_session_terminated_reason_classification(reason, want_terminated, want_cause):
    assert is_session_terminated_reason(reason) is want_terminated
    assert session_termination_cause(reason) == want_cause


def test_session_terminated_error_carries_cause_and_is_retryable():
    err = SessionTerminatedError(
        "session_terminated:guest_agent_liveness", termination_cause="guest_agent_liveness"
    )

    assert err.termination_cause == "guest_agent_liveness"
    assert err.retryable is True
    # A session terminated before the call has no platform-reported cause.
    assert SessionTerminatedError("session already terminated").termination_cause is None


_PREFIX = "check the repository, ref and access token: "


@pytest.mark.parametrize(
    ("details", "want_retryable", "want_stderr"),
    [
        (
            f"git clone failed (exit_code=128); {_PREFIX}"
            "fatal: unable to access 'https://github.com/x/y': Recv failure: Connection reset by peer",
            True,
            "fatal: unable to access 'https://github.com/x/y': Recv failure: Connection reset by peer",
        ),
        (
            f"git fetch PR failed (exit_code=128); {_PREFIX}fatal: Authentication failed for 'https://github.com/x/y'",
            False,
            "fatal: Authentication failed for 'https://github.com/x/y'",
        ),
        (
            f"git clone failed (exit_code=128); {_PREFIX}fatal: repository 'https://github.com/x/y' not found",
            False,
            "fatal: repository 'https://github.com/x/y' not found",
        ),
        (
            f"git fetch PR failed (exit_code=128); {_PREFIX}fatal: fetch-pack: invalid index-pack output",
            False,
            "fatal: fetch-pack: invalid index-pack output",
        ),
        (f"git clone failed (exit_code=128); {_PREFIX}something unexpected", False, "something unexpected"),
    ]
    + [
        (f"git clone failed (exit_code=128); {_PREFIX}{case['stderr']}", case["retryable"], case["stderr"])
        for case in PARITY_VECTORS["git_failures"]
    ],
)
def test_git_failure_classification(details, want_retryable, want_stderr):
    mapped = map_rpc_error(FakeRpcError("FAILED_PRECONDITION", details))
    assert isinstance(mapped, GitOperationFailedError)
    assert mapped.retryable is want_retryable
    assert mapped.exit_code == 128
    # stderr must be just the git output, not the engine wrapper prefix.
    assert mapped.stderr == want_stderr
    # Must not collapse into the un-actionable InvalidStateError.
    assert not isinstance(mapped, InvalidStateError)


def test_volume_get_populates_active_attachments():
    rpc = FakeRPC()
    rpc.get_volume_resp = _MockGetVolumeResp(
        volume=pb.Volume(
            id="vol-1", workspace_id="ws-1", name="data", size_bytes=10 * GiB, state=pb.VOLUME_STATE_IN_USE
        ),
        active_attachments=[
            pb.VolumeAttachment(
                id="att-1",
                volume_id="vol-1",
                session_id="sess-1",
                mount_path="/data",
                readonly=True,
                state="ATTACHED",
            ),
            pb.VolumeAttachment(
                id="att-2",
                volume_id="vol-1",
                session_id="sess-2",
                mount_path="/shared",
                readonly=True,
                state="ATTACHED",
            ),
        ],
    )
    vol = Client(rpc=rpc).volumes.get("vol-1")

    assert vol.state == "IN_USE"
    assert len(vol.active_attachments) == 2
    att = vol.active_attachments[0]
    assert isinstance(att, VolumeAttachment)
    assert att.id == "att-1"
    assert att.volume_id == "vol-1"
    assert att.session_id == "sess-1"
    assert att.mount_path == "/data"
    assert att.read_only is True
    assert att.state == "ATTACHED"


def test_volume_is_deletable():
    rpc = FakeRPC()
    rpc.get_volume_resp = _MockGetVolumeResp(
        volume=pb.Volume(
            id="vol-1", workspace_id="ws-1", name="d", size_bytes=GiB, state=pb.VOLUME_STATE_AVAILABLE
        ),
    )
    vol = Client(rpc=rpc).volumes.get("vol-1")
    assert vol.is_deletable() is True


def test_volume_not_deletable_when_attached():
    rpc = FakeRPC()
    rpc.get_volume_resp = _MockGetVolumeResp(
        volume=pb.Volume(
            id="vol-1", workspace_id="ws-1", name="d", size_bytes=GiB, state=pb.VOLUME_STATE_AVAILABLE
        ),
        active_attachments=[
            pb.VolumeAttachment(
                id="att-1", volume_id="vol-1", session_id="s", mount_path="/d", state="ATTACHED"
            )
        ],
    )
    vol = Client(rpc=rpc).volumes.get("vol-1")
    assert vol.is_deletable() is False


def test_volume_delete_retries_on_sync_pending(monkeypatch):
    monkeypatch.setattr("tenki_sandbox.resources.time.sleep", lambda _: None)

    call_count = 0

    class RetryRPC(FakeRPC):
        def delete_volume(self, req):
            nonlocal call_count
            call_count += 1
            if call_count < 3:
                raise FakeRpcError("FAILED_PRECONDITION", "volume sync pending")

    client = Client(rpc=RetryRPC())
    client.volumes.delete("vol-1")  # should not raise
    assert call_count == 3


def test_volume_delete_raises_after_deadline(monkeypatch):
    import time as _time

    # Monotonic returns an increasing counter; make the second call already past deadline.
    calls = [0]
    start = _time.monotonic()

    def fake_monotonic():
        calls[0] += 1
        # First call (inside delete to set deadline): return start.
        # Subsequent calls (inside the loop to check deadline): return start + 120 (past 60s).
        return start if calls[0] == 1 else start + 120

    monkeypatch.setattr("tenki_sandbox.resources.time.monotonic", fake_monotonic)
    monkeypatch.setattr("tenki_sandbox.resources.time.sleep", lambda _: None)

    call_count = 0

    class AlwaysFailRPC(FakeRPC):
        def delete_volume(self, req):
            nonlocal call_count
            call_count += 1
            raise FakeRpcError("FAILED_PRECONDITION", "volume sync pending")

    client = Client(rpc=AlwaysFailRPC())
    with pytest.raises(VolumeSyncPendingError):
        client.volumes.delete("vol-1")
    assert call_count == 1


@pytest.mark.parametrize(
    ("code", "details", "want"),
    [
        ("NOT_FOUND", "template build 0193 not found", "TemplateBuildNotFoundError"),
        ("NOT_FOUND", "template base not found", "TemplateNotFoundError"),
        ("NOT_FOUND", "", "SessionNotFoundError"),
        ("NOT_FOUND", "registry image for snapshot abc not found", "RegistryImageNotFoundError"),
        ("NOT_FOUND", "open /mnt/volume/a.txt: no such file or directory", "FileNotFoundError"),
        ("NOT_FOUND", "stat /data/snapshot/x: no such file or directory", "FileNotFoundError"),
        ("NOT_FOUND", "snapshot not found for session abc", "SessionNotFoundError"),
        ("NOT_FOUND", "volume not found for session abc", "SessionNotFoundError"),
        ("NOT_FOUND", "volume for snapshot abc not found", "SnapshotNotFoundError"),
        ("NOT_FOUND", "artifact expired", "SessionExpiredError"),
        ("RESOURCE_EXHAUSTED", "volume limit reached for workspace", "VolumeLimitExceededError"),
        ("RESOURCE_EXHAUSTED", "no capacity in region", "CapacityUnavailableError"),
        ("RESOURCE_EXHAUSTED", "workspace quota exceeded", "QuotaExceededError"),
        ("UNAVAILABLE", "ssh endpoint unavailable", "SSHUnavailableError"),
    ],
)
def test_error_mapping_matches_go_and_typescript(code, details, want):
    mapped = map_rpc_error(FakeRpcError(code, details))
    assert type(mapped).__name__ == want
    assert getattr(tenki_sandbox, want) is type(mapped)


@pytest.mark.parametrize(
    ("code", "details", "old"),
    [
        ("NOT_FOUND", "template build not found", "TemplateNotFoundError"),
        ("NOT_FOUND", "artifact not found", "SessionNotFoundError"),
        ("RESOURCE_EXHAUSTED", "session volume limit exceeded", "QuotaExceededError"),
        ("RESOURCE_EXHAUSTED", "tailnet capacity exhausted", "QuotaExceededError"),
        ("FAILED_PRECONDITION", "snapshot not yet durable", "InvalidStateError"),
        ("FAILED_PRECONDITION", "session is not ready for ssh key updates", "InvalidStateError"),
    ],
)
def test_new_error_types_still_match_previous_handlers(code, details, old):
    assert isinstance(map_rpc_error(FakeRpcError(code, details)), getattr(tenki_sandbox, old))


def test_unavailable_stays_retryable():
    assert map_rpc_error(FakeRpcError("UNAVAILABLE", "ssh endpoint unavailable")).retryable
    assert map_rpc_error(FakeRpcError("UNAVAILABLE", "upstream connect error")).retryable


def test_container_image_errors_map_by_failure_code():
    from tenki_sandbox import (
        ContainerImageError,
        ContainerImagePullFailedError,
        ContainerImageTooLargeError,
        ContainerImageUnsupportedError,
        TemplateBuildFailedError,
    )
    from tenki_sandbox.errors import template_build_failed_error
    from tenki_sandbox.models import TemplateBuild, TemplateBuildFailure

    pull = map_rpc_error(
        _ConnectError("failed_precondition", "IMAGE_NOT_FOUND: index.docker.io/library/nope:1 was not found")
    )
    assert isinstance(pull, ContainerImagePullFailedError)
    assert isinstance(pull, TemplateBuildFailedError)
    assert pull.code == "IMAGE_NOT_FOUND"
    assert pull.build is None
    assert isinstance(
        map_rpc_error(_ConnectError("failed_precondition", "IMAGE_PLATFORM_UNSUPPORTED: no linux/amd64 image")),
        ContainerImageUnsupportedError,
    )
    assert isinstance(
        map_rpc_error(_ConnectError("failed_precondition", "IMAGE_REGISTRY_AUTH_FAILED: the registry rejected it")),
        ContainerImagePullFailedError,
    )
    assert isinstance(
        map_rpc_error(_ConnectError("unavailable", "IMAGE_REGISTRY_UNAVAILABLE: could not resolve x")),
        UnavailableError,
    )
    assert isinstance(
        map_rpc_error(_ConnectError("failed_precondition", "IMAGE_SOMETHING_NEW: x")), InvalidStateError
    )

    def failed(code: str):
        return template_build_failed_error(
            TemplateBuild(
                id="b",
                template_id="t",
                state="FAILED",
                failure=TemplateBuildFailure(code=code, message="the image is larger than the 10 GiB limit"),
            )
        )

    too_large = failed("IMAGE_TOO_LARGE")
    assert isinstance(too_large, ContainerImageTooLargeError)
    assert isinstance(too_large, TemplateBuildFailedError)
    assert str(too_large) == "the image is larger than the 10 GiB limit"
    assert isinstance(failed("IMAGE_DISK_TOO_SMALL"), ContainerImageTooLargeError)
    assert isinstance(failed("IMAGE_NO_SHELL"), ContainerImageUnsupportedError)
    assert isinstance(failed("IMAGE_PULL_FAILED"), ContainerImagePullFailedError)
    other = failed("IMAGE_USER_UNKNOWN")
    assert type(other) is TemplateBuildFailedError
    assert not isinstance(other, ContainerImageError)


def test_validate_create_resources_rejects_memory_below_floor():
    tenki_sandbox.validate_create_resources(cpu_cores=1, memory_mb=256, disk_size_gb=None)

    with pytest.raises(InvalidResourceConfigError, match="memory_mb must be between 256 and 524288"):
        tenki_sandbox.validate_create_resources(cpu_cores=1, memory_mb=128, disk_size_gb=None)


_GIT_MESSAGE = (
    "git clone failed (exit_code=128); check the repository, ref and access token: fatal: repository not found"
)


@pytest.mark.parametrize(
    ("name", "message", "want", "want_retryable"),
    [
        (
            "When_tenki_disabled_the_storage_connection_then_should_report_it_disabled",
            'storage connection "Build cache" was disabled by Tenki; contact support',
            StorageConnectionDisabledError,
            False,
        ),
        (
            "When_luxor_disabled_the_storage_connection_then_should_report_it_disabled",
            'storage connection "Build cache" was disabled by Luxor; contact support',
            StorageConnectionDisabledError,
            False,
        ),
        ("When_the_snapshot_is_not_durable_then_should_report_it", "snapshot not yet durable", SnapshotNotDurableError, False),
        (
            "When_a_template_build_is_in_progress_before_termination_then_should_report_the_build",
            "template build already in progress; session terminated",
            tenki_sandbox.TemplateBuildInProgressError,
            False,
        ),
        (
            "When_a_session_terminates_during_git_then_should_report_termination",
            "git clone failed (exit_code=128); TLS session terminated Permission denied",
            tenki_sandbox.SessionTerminatedError,
            True,
        ),
        ("When_git_fails_then_should_return_a_git_operation_error", _GIT_MESSAGE, GitOperationFailedError, False),
        ("When_ssh_is_not_enabled_then_should_report_ssh_unavailable", "ssh is not enabled for this sandbox", tenki_sandbox.SSHUnavailableError, False),
        ("When_the_sandbox_is_not_ready_then_should_report_invalid_state", "sandbox is not ready", InvalidStateError, False),
        (
            "When_session_metrics_are_not_configured_then_should_report_invalid_state",
            "sandbox session metrics are not configured",
            InvalidStateError,
            False,
        ),
    ]
    + [
        (
            f"When_the_server_says_{case['message']}_then_should_map_it",
            case["message"],
            {"base_image_unavailable": BaseImageUnavailableError, "invalid_state": InvalidStateError}[case["error"]],
            False,
        )
        for case in PARITY_VECTORS["failed_preconditions"]
    ],
)
def test_map_rpc_error_failed_precondition(name, message, want, want_retryable):
    mapped = map_rpc_error(FakeRpcError("FAILED_PRECONDITION", message))

    assert (type(mapped), str(mapped), getattr(mapped, "retryable", False), isinstance(mapped, InvalidStateError)) == (
        want,
        message,
        want_retryable,
        want in (InvalidStateError, BaseImageUnavailableError, SnapshotNotDurableError, tenki_sandbox.SSHUnavailableError),
    )


def test_storage_connection_disabled_error_is_exported():
    assert tenki_sandbox.StorageConnectionDisabledError is StorageConnectionDisabledError


@pytest.mark.parametrize("case", PARITY_VECTORS["reasons"])
def test_termination_cause(case):
    assert session_termination_cause(case["reason"]) == case["cause"]


@given(st.text(alphabet="abcdef_", min_size=1), st.text())
def test_termination_cause_ignores_detail(cause, detail):
    assert session_termination_cause(f"session_terminated: {cause} :{detail}") == cause


@given(
    st.sampled_from(["TLS", "HTTP 503", "early EOF"]),
    st.from_regex(r"[0-9a-f]{7,40}", fullmatch=True),
    st.sampled_from(["Authentication failed", "Permission denied", "Repository not found"]),
)
def test_terminal_git_failure_outranks_transient_hint(transient, ref, terminal):
    message = f"git clone failed (exit_code=128); {transient} {ref} {terminal}"
    error = map_rpc_error(FakeRpcError("FAILED_PRECONDITION", message))
    assert isinstance(error, GitOperationFailedError)
    assert not error.retryable


def _async_vol(state=pb.VOLUME_STATE_AVAILABLE) -> pb.Volume:
    return pb.Volume(id="vol-1", workspace_id="ws-1", name="cache", size_bytes=1024, state=state)


class VolumeRPC(FakeControlRPC):
    def __init__(self, states):
        super().__init__()
        self._states = iter(states)

    async def create_volume(self, req):
        self._record("create_volume", req)
        return pb.CreateVolumeResponse(volume=_async_vol())

    async def get_volume(self, req):
        return pb.GetVolumeResponse(volume=_async_vol(state=next(self._states)))


async def test_async_volume_create():
    rpc = VolumeRPC([])
    vol = await AsyncClient(rpc=rpc).volumes.create(workspace_id="ws-1", name="cache", size_bytes=1024)
    assert vol.id == "vol-1"
    assert rpc.requests["create_volume"][-1].name == "cache"


async def test_async_volume_wait_ready_polls():
    rpc = VolumeRPC([pb.VOLUME_STATE_UNSPECIFIED, pb.VOLUME_STATE_UNSPECIFIED, pb.VOLUME_STATE_AVAILABLE])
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
    snapshot = await AsyncClient(rpc=rpc).snapshots.create_and_wait("session-1", timeout=5)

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
        await AsyncClient(rpc=FailedSnapshotRPC()).snapshots.wait_ready("snap-1", timeout=5)
    assert excinfo.value.failure_reason == "rootfs capture failed"
    assert isinstance(excinfo.value, RuntimeError)


async def test_async_snapshot_wait_ready_timeout_explains_how_to_keep_waiting():
    class CreatingSnapshotRPC(FakeControlRPC):
        async def get_snapshot(self, req):
            return pb.GetSnapshotResponse(
                snapshot=pb.Snapshot(id=req.snapshot_id, state=pb.SNAPSHOT_STATE_CREATING)
            )

    with pytest.raises(SnapshotWaitTimeoutError, match=r"wait_ready\('snap-1'\)") as excinfo:
        await AsyncClient(rpc=CreatingSnapshotRPC()).snapshots.wait_ready("snap-1", timeout=0.01)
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
            state = pb.SNAPSHOT_STATE_READY if now >= ready_at else pb.SNAPSHOT_STATE_CREATING
            return pb.GetSnapshotResponse(snapshot=pb.Snapshot(id=req.snapshot_id, state=state))

    await AsyncClient(rpc=BecomesReadyRPC()).snapshots.wait_ready("snap-1", timeout=30)
    assert set(sleeps) == {0.1}
    assert now - ready_at <= 0.1 + 1e-9


def _durability_rpc(**fields):
    class DurabilityRPC(FakeControlRPC):
        async def get_snapshot(self, req):
            return pb.GetSnapshotResponse(snapshot=pb.Snapshot(id=req.snapshot_id, **fields))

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
        return pb.GetSnapshotResponse(snapshot=pb.Snapshot(id=req.snapshot_id, **fields))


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
async def test_async_snapshot_wait_durable_stops_on_first_poll(monkeypatch, answer, error, match):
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
    with pytest.raises(SnapshotWaitTimeoutError, match=r"wait_durable\('snap-1'\)") as excinfo:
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
    assert dict(rpc.requests["build_template"][-1].build_env) == {"NODE_ENV": "production"}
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


@given(st.sampled_from([("UNAUTHENTICATED", UnauthorizedError), ("PERMISSION_DENIED", PermissionDeniedError)]),
       st.text(alphabet="abcdef0123456789 "))
def test_access_status_outranks_git_hints(status, detail):
    code, expected = status
    message = f"git clone failed (exit_code=128); HTTP 503 {detail}"
    assert isinstance(map_rpc_error(FakeRpcError(code, message)), expected)
