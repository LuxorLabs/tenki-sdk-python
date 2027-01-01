from __future__ import annotations

import builtins
import json
import re
from dataclasses import dataclass
from typing import Any


class SandboxError(Exception):
    retryable = False


class PaginationStalledError(SandboxError):
    pass


class MissingAuthTokenError(SandboxError):
    def __init__(self) -> None:
        super().__init__(
            "missing auth token: set LUXOR_AUTH_TOKEN or LUXOR_API_KEY"
            " (or TENKI_AUTH_TOKEN or TENKI_API_KEY)"
        )


class UnauthorizedError(SandboxError):
    pass


class InvalidAuthTokenError(UnauthorizedError):
    def __init__(self) -> None:
        super().__init__(
            "invalid auth token: expected an API key or service token starting with lx_ or tk_"
        )


class PermissionDeniedError(SandboxError):
    pass


class SessionNotFoundError(SandboxError):
    pass


class FileNotFoundError(SandboxError, builtins.FileNotFoundError):  # noqa: A001 - mirrors the TS/Go SDK error name
    """Raised when a filesystem path does not exist in the sandbox.

    Shadows the builtin name when imported directly; it also subclasses the
    builtin ``FileNotFoundError`` (and therefore ``OSError``), so handlers
    written for the builtin still catch it.
    """


class FileTooLargeError(SandboxError):
    """Raised when a unary ``read_bytes`` or ``write_bytes`` refuses a file above
    ``max_bytes``; use ``read_stream`` or ``write_stream`` instead. ``operation``
    is ``"ReadFile"`` or ``"WriteFile"``. ``size_bytes`` is a lower bound when the
    guest could not stat the file's size.
    """

    def __init__(self, message: str, *, operation: str, size_bytes: int, max_bytes: int) -> None:
        super().__init__(message)
        self.operation = operation
        self.size_bytes = size_bytes
        self.max_bytes = max_bytes


class SessionTerminatedError(SandboxError):
    """Raised when the session is gone: already terminated when the call was
    made, or torn down by the platform mid-stream.

    ``termination_cause`` carries the machine-readable cause when the platform
    reported one on a torn-down stream (e.g. ``guest_agent_liveness``); it is
    ``None`` for a session that was already terminated. ``retryable`` is always
    true — the command did not finish, so retrying on a fresh session is the
    recovery.
    """

    retryable = True

    def __init__(self, *args: object, termination_cause: str | None = None) -> None:
        super().__init__(*args)
        self.termination_cause = termination_cause


class _SessionTerminalStateError(SessionTerminatedError, RuntimeError):
    """A wait observed a terminal state; also a RuntimeError for older callers."""


class InvalidStateError(SandboxError):
    pass


class InvalidArgumentError(SandboxError, ValueError):
    pass


class UnavailableError(SandboxError):
    retryable = True


class _DataPlaneUnavailableError(SandboxError, RuntimeError):
    """Keep the endpoint failure recognizable through file RPC error mapping."""


class CommandTimeoutError(SandboxError):
    pass


class QuotaExceededError(SandboxError):
    pass


class VolumeLimitExceededError(QuotaExceededError):
    """Also a QuotaExceededError, which older SDK versions raised here."""


class CapacityUnavailableError(QuotaExceededError):
    """Also a QuotaExceededError, which older SDK versions raised here."""


class PortLimitExceededError(SandboxError):
    pass


class InboundDisabledError(SandboxError):
    pass


class RateLimitedError(SandboxError):
    retryable = True


class VolumeNotFoundError(SandboxError):
    pass


class EgressPolicyNotFoundError(SandboxError):
    pass


class StorageConnectionNotFoundError(SandboxError):
    pass


class StorageMountNotFoundError(SandboxError):
    pass


class StorageMountAttachCancelledError(SandboxError):
    """A detach of the same mount landed before the attach finished."""


class StorageConnectionDisabledError(SandboxError):
    """Luxor disabled the storage connection; contact support to restore it."""


class VolumeInUseError(SandboxError):
    pass


class VolumeSyncPendingError(SandboxError):
    pass


class SnapshotNotFoundError(SandboxError):
    pass


class SnapshotNotDurableError(InvalidStateError):
    """Also an InvalidStateError, which older SDK versions raised here."""


class SessionExpiredError(SessionNotFoundError):
    """Also a SessionNotFoundError, which older SDK versions raised here."""


class UploadSessionExpiredError(SessionExpiredError):
    """The sandbox lifetime elapsed during an upload."""


class UploadStalledError(SandboxError, TimeoutError):
    """An upload made no progress before the idle timeout."""


class SnapshotFailedError(SandboxError, RuntimeError):
    """A waited-on snapshot reached FAILED; also a RuntimeError for older callers."""

    def __init__(self, message: str, failure_reason: str = "") -> None:
        super().__init__(message)
        self.failure_reason = failure_reason


class SnapshotWaitTimeoutError(SandboxError, TimeoutError):
    """A snapshot wait timed out; also a TimeoutError for older callers."""


class PauseFailedError(SandboxError):
    pass


class PauseWaitCancelledError(SandboxError):
    """Local pause observation was cancelled; the remote pause continues."""


class ResumeFailedError(SandboxError):
    pass


class ResumeWaitCancelledError(SandboxError):
    """Local resume observation was cancelled; the remote resume continues."""


class ResumeWaitTimeoutError(SandboxError, TimeoutError):
    """A resume did not reach RUNNING in time; it may still land. Also a TimeoutError."""


class VolumeDetachWaitTimeoutError(SandboxError, TimeoutError):
    """A volume detach did not finish in time; it is still in progress. Also a TimeoutError."""


class TemplateNotFoundError(SandboxError):
    pass


class TemplateBuildNotFoundError(TemplateNotFoundError):
    """Also a TemplateNotFoundError, which older SDK versions raised here."""


class RegistryImageNotFoundError(SandboxError):
    pass


class RegistryCredentialNotFoundError(SandboxError):
    """The registry credential does not exist or belongs to another workspace."""


class RegistryCredentialRoleUnavailableError(SandboxError):
    """This deployment does not support AWS role registry credentials; use AWS access keys."""


class TemplateExistsError(SandboxError):
    pass


class TemplateBuildFailedError(SandboxError):
    def __init__(self, message: str, build=None) -> None:
        super().__init__(message)
        self.build = build


class ContainerImageError(TemplateBuildFailedError):
    """The container image base failed to resolve, pull or convert.

    ``code`` is the server's IMAGE_* failure code; ``build`` is None when the
    build request was rejected before a build started.
    """

    def __init__(self, message: str, code: str, build=None) -> None:
        super().__init__(message, build)
        self.code = code


class ContainerImageUnsupportedError(ContainerImageError):
    """The image cannot boot as a sandbox: no shell, not linux/amd64, or an unsupported manifest or layer."""


class ContainerImageTooLargeError(ContainerImageError):
    """The image exceeds the image size limit or the template's disk."""


class ContainerImagePullFailedError(ContainerImageError):
    """The registry refused, could not find, or failed to serve the image."""


# Same table as CONTAINER_IMAGE_ERRORS in errors.ts and containerImageErrorKinds in errors.go.
_CONTAINER_IMAGE_ERRORS: dict[str, type[ContainerImageError]] = {
    "IMAGE_NO_SHELL": ContainerImageUnsupportedError,
    "IMAGE_PLATFORM_UNSUPPORTED": ContainerImageUnsupportedError,
    "IMAGE_MANIFEST_UNSUPPORTED": ContainerImageUnsupportedError,
    "IMAGE_LAYER_INVALID": ContainerImageUnsupportedError,
    "IMAGE_TOO_LARGE": ContainerImageTooLargeError,
    "IMAGE_DISK_TOO_SMALL": ContainerImageTooLargeError,
    "IMAGE_PULL_FAILED": ContainerImagePullFailedError,
    "IMAGE_NOT_FOUND": ContainerImagePullFailedError,
    "IMAGE_UNAUTHORIZED": ContainerImagePullFailedError,
    "IMAGE_REGISTRY_CREDENTIAL_MISSING": ContainerImagePullFailedError,
    "IMAGE_REGISTRY_CREDENTIAL_AMBIGUOUS": ContainerImagePullFailedError,
    "IMAGE_REGISTRY_AUTH_FAILED": ContainerImagePullFailedError,
    "IMAGE_REGISTRY_BLOCKED": ContainerImagePullFailedError,
    "IMAGE_DIGEST_MISMATCH": ContainerImagePullFailedError,
}

_CONTAINER_IMAGE_CODE = re.compile(r"^(IMAGE_[A-Z_]+): ")


def template_build_failed_error(build) -> TemplateBuildFailedError:
    """The error a FAILED build raises: a ContainerImageError subclass for container image failures."""
    failure = getattr(build, "failure", None)
    message = (failure.message if failure else None) or build.error or "template build failed"
    kind = _CONTAINER_IMAGE_ERRORS.get(failure.code) if failure else None
    if kind is not None:
        return kind(message, failure.code, build)
    return TemplateBuildFailedError(message, build)


class ContainerImageWaitTimeoutError(SandboxError, TimeoutError):
    """The local image preparation deadline expired. The build may still finish."""


class ContainerImageNotReadyError(SandboxError):
    """The container image is still being prepared; ``build_id`` is the template build to follow before retrying the create."""

    retryable = True

    def __init__(self, message: str, build_id: str) -> None:
        super().__init__(message)
        self.build_id = build_id


# Same pattern as IMAGE_NOT_READY in errors.ts and imageNotReadyRe in errors.go.
_IMAGE_NOT_READY = re.compile(r"^IMAGE_NOT_READY: .*template build ([0-9a-f-]{36})")


class TemplateBuildInProgressError(SandboxError):
    pass


class BaseImageUnavailableError(InvalidStateError):
    """No host offers the requested base image version yet; also an InvalidStateError, which older SDK versions raised here."""


class _TemplateBuildWaitTimeout(TimeoutError):
    """Distinguishes local wait expiry from a timeout raised by an event handler."""


class TemplateBuildWaitCancelledError(SandboxError):
    """Local build observation was cancelled; the remote build keeps running."""

    def __init__(self, message: str, build=None) -> None:
        super().__init__(message)
        self.build = build


_VIOLATION_PATH = re.compile(r"^[A-Za-z_][\w]*(?:\[[^\]]*\])*(?:\.[A-Za-z_]\w*(?:\[[^\]]*\])*)*(?=: )")
_PATH_TOKEN = re.compile(r"\[[^\]]*\]|\w+")


def _camel_violation_path(violation: str) -> str:
    """Spells a violation's field path as the spec JSON and the other SDKs do: base.containerImage.ref."""
    match = _VIOLATION_PATH.match(violation)
    if not match:
        return violation

    def camel(token: re.Match) -> str:
        text = token.group(0)
        if text.startswith("["):
            return text
        head, *rest = text.split("_")
        return head + "".join(part[:1].upper() + part[1:] for part in rest)

    return _PATH_TOKEN.sub(camel, match.group(0)) + violation[match.end() :]


class TemplateSpecValidationError(InvalidArgumentError):
    """Aggregate template spec validation failure, local or from the server.

    ``violations`` holds every field-addressable message found, with field
    paths spelled as in the spec JSON; server validation remains authoritative.
    Also an InvalidArgumentError, which older SDK versions raised for server
    validation failures.
    """

    def __init__(self, violations) -> None:
        self.violations = tuple(_camel_violation_path(str(v)) for v in violations)
        message = "invalid template spec"
        if self.violations:
            message += ": " + "; ".join(self.violations)
        super().__init__(message)


class TemplateRuntimeFailedError(SandboxError):
    def __init__(self, message: str, sandbox=None) -> None:
        super().__init__(message)
        self.sandbox = sandbox
        self.reason = message


class WaitReadyFailedError(SandboxError):
    """A readiness wait failed after the server admitted the sandbox."""

    def __init__(self, message: str, sandbox=None) -> None:
        super().__init__(message)
        self.sandbox = sandbox


class ForkFailedError(SandboxError):
    """A fork failed after its snapshot was created; ``sandboxes`` were created before
    the failure and keep running until closed. ``cause`` is the mapped error."""

    def __init__(
        self,
        message: str,
        *,
        snapshot_id: str,
        sandboxes=(),
        cause: SandboxError | None = None,
    ) -> None:
        super().__init__(message)
        self.snapshot_id = snapshot_id
        self.sandboxes = tuple(sandboxes)
        self.cause = cause


class StreamClosedError(SandboxError):
    pass


class IncompleteWriteError(SandboxError):
    """The sandbox acknowledged a write without saving every byte sent."""


def ensure_full_write(path: str, sent: int, written: int) -> None:
    if written != sent:
        raise IncompleteWriteError(f"write incomplete: {path}: sent {sent} bytes, sandbox wrote {written}")


class InvalidResourceConfigError(SandboxError, ValueError):
    pass


class SSHUnavailableError(InvalidStateError):
    """Also an InvalidStateError, which older SDK versions raised here."""


class GitOperationFailedError(SandboxError):
    """Classifies an in-guest git failure surfaced by node-agent as
    FailedPrecondition.
    """

    def __init__(
        self,
        message: str,
        *,
        stderr: str = "",
        exit_code: int | None = None,
        retryable: bool = False,
    ) -> None:
        super().__init__(message)
        self.message = message
        self.stderr = stderr
        self.exit_code = exit_code
        self.retryable = retryable


def _gib(value: int) -> str:
    """Render bytes in GiB/MiB. The ticket calls for GiB consistently; disks are
    provisioned in GiB and the dashboard says GiB."""
    if value >= 1024**3:
        return f"{value / 1024**3:.2f} GiB"
    if value >= 1024**2:
        return f"{value / 1024**2:.0f} MiB"
    return f"{value} B"


@dataclass
class CommandFailedError(SandboxError):
    result: Any

    def __post_init__(self) -> None:
        message = (
            f"command failed: exit_code={self.result.exit_code} "
            f"argv={' '.join(self.result.argv)!r}"
        )
        # A full disk is the one cause the command's own output routinely fails
        # to name - pip reports ENOENT, goose reports nothing - so say it here,
        # where check=True callers actually look.
        disk = getattr(self.result, "disk", None)
        if disk is not None and disk.exhausted:
            message += (
                f"; the sandbox disk ran out of space during this command "
                f"({_gib(disk.min_available_bytes)} free at its lowest, of "
                f"{_gib(disk.total_bytes)} total). Recreate the sandbox with a "
                f"larger disk_size_gb (5-100, default 5)."
            )
        super().__init__(message)


# A host that would ignore a named exec user and run the command as the session user.
RUN_AS_USER_UNSUPPORTED = "this sandbox's host does not support running commands as a user"
FILE_USER_UNSUPPORTED = "this sandbox's host does not support file calls as a user"


class CapabilityUnavailableError(SandboxError):
    def __init__(self, *args: object, primitive: str = "") -> None:
        super().__init__(*args)
        self.primitive = primitive


class PrimitiveTimeoutError(CapabilityUnavailableError):
    pass


# Platform-teardown exit reasons, formatted ``session_terminated:<cause>[: detail]``
# by node-agent. See the matching block in errors.ts / run.go.
SESSION_TERMINATED_REASON_PREFIX = "session_terminated"


def is_session_terminated_reason(reason: str) -> bool:
    return reason.startswith(SESSION_TERMINATED_REASON_PREFIX)


def session_termination_cause(reason: str) -> str:
    """Extracts the cause token from a ``session_terminated:<cause>[: detail]`` reason."""
    prefix = f"{SESSION_TERMINATED_REASON_PREFIX}:"
    if not reason.startswith(prefix):
        return ""
    return reason[len(prefix) :].split(":", 1)[0].strip()


# Same pattern as fileTooLargeRe in errors.go and FILE_TOO_LARGE in errors.ts.
_FILE_TOO_LARGE = re.compile(
    r"file too large for (ReadFile|WriteFile): size_bytes=(\d{1,18}) max_bytes=(\d{1,18})"
)

# A guest agent without a primitive answers with this text; older node agents relay it as
# INTERNAL, newer as UNIMPLEMENTED. Same pattern as legacyGuestUnknownRequestRe in errors.go
# and LEGACY_GUEST_UNKNOWN_REQUEST in errors.ts.
_LEGACY_GUEST_UNKNOWN_REQUEST = re.compile(r"unknown request type: \*sandboxv1\.GuestRequest_(\w+)")

# Git failure classification — see the matching block in errors.ts / errors.go.
_GIT_FAILURE = re.compile(r"git .*failed \(exit_code=", re.IGNORECASE)
_GIT_EXIT_CODE = re.compile(r"\(exit_code=(\d+)\)")
_GIT_STDERR = re.compile(
    r"; check the repository, ref and access token: (.+)", re.DOTALL
)
_TRANSIENT_GIT = re.compile(
    r"Recv failure|Connection reset by peer|Could not resolve host|Failed to connect"
    r"|Connection timed out|TLS|gnutls_handshake|SSL_ERROR|RPC failed|HTTP 5\d\d"
    r"|\b(429|503)\b|early EOF|remote end hung up unexpectedly|unexpected disconnect",
    re.IGNORECASE,
)
_TERMINAL_GIT = re.compile(
    r"Authentication failed|could not read Username|terminal prompts disabled"
    r"|Repository not found|fatal: repository .* not found|Permission denied|\b403\b"
    r"|invalid credentials|pathspec|did not match any",
    re.IGNORECASE,
)


def _grpc_status_message_class():
    from google.protobuf import any_pb2, descriptor_pb2, descriptor_pool, message_factory

    _ = any_pb2.Any
    pool = descriptor_pool.Default()
    name = "tenki.sdk.internal.Status"
    try:
        descriptor = pool.FindMessageTypeByName(name)
    except KeyError:
        file_proto = descriptor_pb2.FileDescriptorProto(
            name="tenki/sdk/internal/status.proto",
            package="tenki.sdk.internal",
            dependency=["google/protobuf/any.proto"],
        )
        status = file_proto.message_type.add(name="Status")
        status.field.add(name="code", number=1, label=1, type=5)
        status.field.add(name="message", number=2, label=1, type=9)
        status.field.add(
            name="details",
            number=3,
            label=3,
            type=11,
            type_name=".google.protobuf.Any",
        )
        descriptor = pool.Add(file_proto).message_types_by_name["Status"]
    return message_factory.GetMessageClass(descriptor)


def _grpc_status_details(err: Exception):
    trailing_metadata = getattr(err, "trailing_metadata", None)
    if not callable(trailing_metadata):
        return ()
    try:
        metadata = trailing_metadata() or ()
    except Exception:
        return ()
    for entry in metadata:
        key = getattr(entry, "key", None)
        value = getattr(entry, "value", None)
        if key is None and isinstance(entry, tuple) and len(entry) == 2:
            key, value = entry
        if key != "grpc-status-details-bin" or not isinstance(value, bytes):
            continue
        try:
            status = _grpc_status_message_class()()
            status.ParseFromString(value)
            return tuple(status.details)
        except Exception:
            return ()
    return ()


def _status_detail(err: Exception, message):
    suffix = "/" + message.DESCRIPTOR.full_name
    for detail in _grpc_status_details(err):
        if detail.type_url.endswith(suffix) and detail.Unpack(message):
            return message
    return None


_BASE_IMAGE_UNAVAILABLE_REASON = "BASE_IMAGE_UNAVAILABLE"


def _error_info_reason(err: Exception) -> str:
    """The reason of a google.rpc.ErrorInfo detail, or "" when the error carries none."""
    for detail in _grpc_status_details(_grpc_error(err)):
        if not detail.type_url.endswith("/google.rpc.ErrorInfo"):
            continue
        reason = _first_string_field(detail.value)
        if reason is not None:
            return reason
    return ""


def _read_varint(data: bytes, pos: int) -> tuple[int, int]:
    value = shift = 0
    while True:
        if pos >= len(data) or shift > 63:
            raise ValueError("truncated varint")
        byte = data[pos]
        pos += 1
        value |= (byte & 0x7F) << shift
        if not byte & 0x80:
            return value, pos
        shift += 7


def _first_string_field(data: bytes) -> str | None:
    """Field 1 of a protobuf message as text, or None when it is absent or the bytes are malformed."""
    pos = 0
    try:
        while pos < len(data):
            key, pos = _read_varint(data, pos)
            field, wire_type = key >> 3, key & 0x07
            if wire_type == 0:
                _, pos = _read_varint(data, pos)
            elif wire_type == 1:
                pos += 8
            elif wire_type == 5:
                pos += 4
            elif wire_type == 2:
                length, pos = _read_varint(data, pos)
                if pos + length > len(data):
                    return None
                if field == 1:
                    return data[pos : pos + length].decode("utf-8")
                pos += length
            else:
                return None
    except (ValueError, UnicodeDecodeError):
        return None
    return None


def _template_runtime_failure_detail(err: Exception):
    from ._pb import pb

    return _status_detail(err, pb.TemplateRuntimeFailure())


def _grpc_error(err: Exception) -> Exception:
    """The transports re-raise mapped errors from the gRPC one, so walk the chain back to it."""
    seen: set[int] = set()
    current: BaseException | None = err
    while current is not None and id(current) not in seen:
        seen.add(id(current))
        if callable(getattr(current, "trailing_metadata", None)):
            return current  # type: ignore[return-value]
        current = current.__cause__ or current.__context__
    return err


def map_fork_error(err: Exception, to_sandbox) -> SandboxError:
    """Map a ForkSession failure; a partial-result detail becomes ForkFailedError."""
    from ._pb import pb

    mapped = map_rpc_error(err)
    partial = _status_detail(_grpc_error(err), pb.ForkSessionResponse())
    if partial is None:
        return mapped
    return ForkFailedError(
        str(mapped),
        snapshot_id=partial.snapshot_id,
        sandboxes=[to_sandbox(session) for session in partial.sessions],
        cause=mapped,
    )


def _validation_field_path(path) -> str:
    value = ""
    for element in path.elements:
        if element.field_name:
            if value:
                value += "."
            value += element.field_name
        subscript = element.WhichOneof("subscript")
        if subscript == "string_key":
            value += f"[{json.dumps(element.string_key)}]"
        elif subscript:
            value += f"[{getattr(element, subscript)}]"
    return value


_TEMPLATE_SPEC_ROOTS = {
    "builder_spec", "builderSpec", "base", "container_image", "containerImage",
    "spec_version", "specVersion", "workdir", "context", "build", "steps", "runtime", "user",
}


def _template_spec_violation_details(err: Exception) -> tuple[str, ...]:
    from ._internal.proto.buf.validate import validate_pb2

    violations = []
    for detail in _grpc_status_details(err):
        if not detail.type_url.endswith("/buf.validate.Violations"):
            continue
        proto = validate_pb2.Violations()
        if not detail.Unpack(proto):
            continue
        for violation in proto.violations:
            if not violation.field.elements:
                return ()
            root = violation.field.elements[0]
            # TemplateBuildSpec.resources is field 8. Legacy create/update resources is field 7.
            spec_resources = root.field_name == "resources" and root.field_number == 8
            if root.field_name not in _TEMPLATE_SPEC_ROOTS and not spec_resources:
                return ()
            field = _validation_field_path(violation.field)
            violations.append(
                f"{field}: {violation.message}" if field else violation.message
            )
    return tuple(violations)


def map_template_spec_error(err: Exception) -> SandboxError:
    # The transport already mapped the RPC error; its cause carries the status details.
    source = err.__cause__ if isinstance(err, SandboxError) and err.__cause__ is not None else err
    code_fn = getattr(source, "code", None)
    if callable(code_fn):
        code = code_fn()
        if getattr(code, "name", str(code)) == "INVALID_ARGUMENT":
            violations = _template_spec_violation_details(source)
            if violations:
                return TemplateSpecValidationError(violations)
            return map_rpc_error(source)
    return map_rpc_error(err)


def map_rpc_error(err: Exception) -> SandboxError:
    if isinstance(err, SandboxError):
        return err

    code_name = ""
    details = str(err)
    code_fn = getattr(err, "code", None)
    details_fn = getattr(err, "details", None)
    if callable(code_fn):
        code = code_fn()
        code_name = getattr(code, "name", str(code))
    if callable(details_fn):
        details = details_fn() or details

    msg = details.lower()
    legacy_guest = _LEGACY_GUEST_UNKNOWN_REQUEST.search(details)
    if legacy_guest:
        return CapabilityUnavailableError(details, primitive=legacy_guest.group(1))
    if code_name == "FAILED_PRECONDITION":
        not_ready = _IMAGE_NOT_READY.match(details)
        if not_ready:
            return ContainerImageNotReadyError(details, not_ready.group(1))
        image_code = _CONTAINER_IMAGE_CODE.match(details)
        if image_code and image_code.group(1) in _CONTAINER_IMAGE_ERRORS:
            return _CONTAINER_IMAGE_ERRORS[image_code.group(1)](details, image_code.group(1))
        runtime_failure = _template_runtime_failure_detail(err)
        if runtime_failure is not None:
            from ._convert import sandbox_info

            return TemplateRuntimeFailedError(
                runtime_failure.reason or "template runtime failed",
                sandbox_info(runtime_failure.session),
            )
        if "template runtime failed" in msg:
            return TemplateRuntimeFailedError(details)
    if code_name == "UNAUTHENTICATED":
        return UnauthorizedError(details)
    if code_name == "PERMISSION_DENIED":
        return PermissionDeniedError(details)
    if code_name == "NOT_FOUND":
        # Matched as a prefix first: the message ends with caller-chosen policy names.
        if msg.startswith("egress polic"):
            return EgressPolicyNotFoundError(details)
        if "storage connection" in msg:
            return StorageConnectionNotFoundError(details)
        if "storage mount" in msg:
            return StorageMountNotFoundError(details)
        if "template build" in msg:
            return TemplateBuildNotFoundError(details)
        if "template" in msg:
            return TemplateNotFoundError(details)
        if "registry image" in msg:
            return RegistryImageNotFoundError(details)
        if "registry credential" in msg:
            return RegistryCredentialNotFoundError(details)
        if "no such file or directory" in msg:
            return FileNotFoundError(details)
        if "session" in msg:
            return SessionNotFoundError(details)
        if "snapshot" in msg:
            return SnapshotNotFoundError(details)
        if "volume" in msg:
            return VolumeNotFoundError(details)
        if "artifact" in msg:
            return SessionExpiredError(details)
        return SessionNotFoundError(details)
    if code_name == "ALREADY_EXISTS":
        if "template" in msg:
            return TemplateExistsError(details)
        return SandboxError(details)
    # A GOAWAY-cut stream surfaces as an InvalidArgument "protocol error: incomplete envelope"; keep it untyped.
    if code_name == "INVALID_ARGUMENT" and "protocol error" not in msg:
        return InvalidArgumentError(details)
    if code_name == "DEADLINE_EXCEEDED":
        return CommandTimeoutError(details)
    if code_name == "RESOURCE_EXHAUSTED":
        too_large = _FILE_TOO_LARGE.search(details)
        if too_large:
            return FileTooLargeError(
                details,
                operation=too_large.group(1),
                size_bytes=int(too_large.group(2)),
                max_bytes=int(too_large.group(3)),
            )
        if "maximum exposed ports" in msg:
            return PortLimitExceededError(details)
        if "volume" in msg:
            return VolumeLimitExceededError(details)
        if "rate limit" in msg:
            return RateLimitedError(details)
        if "capacity" in msg:
            return CapacityUnavailableError(details)
        return QuotaExceededError(details)
    if code_name == "FAILED_PRECONDITION":
        if _error_info_reason(err) == _BASE_IMAGE_UNAVAILABLE_REASON:
            return BaseImageUnavailableError(details)
        if "disabled by luxor" in msg or "disabled by tenki" in msg:
            return StorageConnectionDisabledError(details)
        if "snapshot not yet durable" in msg:
            return SnapshotNotDurableError(details)
        if "host advertises" in msg:  # engines that predate the BASE_IMAGE_UNAVAILABLE reason
            return BaseImageUnavailableError(details)
        if "template build already in progress" in msg or "build in progress" in msg:
            return TemplateBuildInProgressError(details)
        if "terminated" in msg:
            return SessionTerminatedError(details)
        if _GIT_FAILURE.search(details):
            retryable = bool(_TRANSIENT_GIT.search(details)) and not bool(
                _TERMINAL_GIT.search(details)
            )
            exit_match = _GIT_EXIT_CODE.search(details)
            exit_code = int(exit_match.group(1)) if exit_match else None
            stderr_match = _GIT_STDERR.search(details)
            stderr = stderr_match.group(1) if stderr_match else ""
            return GitOperationFailedError(
                details, stderr=stderr, exit_code=exit_code, retryable=retryable
            )
        if "sync_pending" in msg or "sync pending" in msg:
            return VolumeSyncPendingError(details)
        if "volume is attached" in msg or "volume is in use" in msg:
            return VolumeInUseError(details)
        if "inbound access is disabled" in msg:
            return InboundDisabledError(details)
        if "role registry credentials are not available" in msg:
            return RegistryCredentialRoleUnavailableError(details)
        if "ssh" in msg:
            return SSHUnavailableError(details)
        return InvalidStateError(details)
    if code_name == "ABORTED" and "cancelled by a detach" in msg:
        return StorageMountAttachCancelledError(details)
    if code_name == "ABORTED" and msg.startswith("resume failed"):
        return ResumeFailedError(details)
    if code_name == "UNAVAILABLE":
        if "ssh" in msg:
            mapped = SSHUnavailableError(details)
            mapped.retryable = True
            return mapped
        return UnavailableError(details)
    return SandboxError(details)


def map_write_error(err: Exception) -> SandboxError:
    """Map errors from write RPCs, the only RPCs whose DATA_LOSS means an incomplete write."""
    mapped = map_rpc_error(err)
    if not isinstance(mapped, IncompleteWriteError) and _has_data_loss_status(err):
        return IncompleteWriteError(str(mapped))
    return mapped


def _has_data_loss_status(err: BaseException) -> bool:
    # The transports raise map_rpc_error(err) from err, so the gRPC status sits somewhere on the __cause__ chain.
    seen: set[int] = set()
    source: BaseException | None = err
    while source is not None and id(source) not in seen:
        seen.add(id(source))
        code_fn = getattr(source, "code", None)
        code = code_fn() if callable(code_fn) else None
        if getattr(code, "name", None) == "DATA_LOSS":
            return True
        source = source.__cause__
    return False
