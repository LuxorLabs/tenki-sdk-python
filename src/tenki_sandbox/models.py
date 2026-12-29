from __future__ import annotations

from dataclasses import dataclass, field
from datetime import datetime, timedelta
from types import MappingProxyType
from typing import TYPE_CHECKING, Any, Callable, Literal, Mapping, Sequence, TypedDict

from .disk import DiskUsage
from .errors import CommandFailedError
from .warning import SandboxWarning

if TYPE_CHECKING:
    from .template_spec import TemplateSpec
    from .secret_files import RuntimeSecretFile


@dataclass(frozen=True)
class SecretVersion:
    """One secret binding of a session and the version it now carries; values never leave the engine."""

    secret_name: str
    version: int
    environment_key: str = ""
    file_path: str = ""


@dataclass(frozen=True)
class SecretsRefresh:
    #: False when every binding already used the current version; the secrets are re-delivered either way.
    changed: bool
    versions: list[SecretVersion] = field(default_factory=list)
    workflow_id: str = ""


@dataclass(frozen=True)
class CommandResult:
    argv: list[str]
    exit_code: int
    stdout: bytes = b""
    stderr: bytes = b""
    signal: str | None = None
    duration_ms: int | None = None
    reason: str | None = None
    errno: int | None = None
    #: Execution budget spent. May be set alongside ``exit_code == 0``.
    timed_out: bool = False
    #: Sandbox filesystem state observed while the command ran. ``None`` when
    #: the guest did not report it.
    disk: DiskUsage | None = None
    #: Output past ``exec(max_output_bytes=...)`` was dropped from this stream.
    stdout_truncated: bool = False
    stderr_truncated: bool = False

    @property
    def ok(self) -> bool:
        return self.exit_code == 0 and not self.signal and not self.timed_out

    @property
    def stdout_text(self) -> str:
        return self.stdout.decode(errors="replace")

    @property
    def stderr_text(self) -> str:
        return self.stderr.decode(errors="replace")

    def check(self) -> "CommandResult":
        if not self.ok:
            raise CommandFailedError(self)
        return self


@dataclass(frozen=True)
class VolumeMount:
    volume_id: str
    mount_path: str
    read_only: bool = False
    state: str = ""


@dataclass(frozen=True)
class EgressHttpRule:
    """Admits matching HTTP requests on an intercepting session.

    ``domains`` take the ``allow_domains`` grammar plus ``"*"``; empty ``methods``
    match any method. Set at most one path field; ``path_regex`` is RE2 and must
    match the whole path.
    """

    domains: tuple[str, ...]
    methods: tuple[str, ...] = ()
    path_exact: str = ""
    path_prefix: str = ""
    path_regex: str = ""


@dataclass(frozen=True)
class StorageSecret:
    """A credential field: an existing s3_storage Luxor Secret, or a value Luxor stores as a new one."""

    secret_name: str = ""
    value: str = ""

    @classmethod
    def named(cls, secret_name: str) -> "StorageSecret":
        return cls(secret_name=secret_name)

    @classmethod
    def from_value(cls, value: str) -> "StorageSecret":
        return cls(value=value)


@dataclass(frozen=True)
class StorageConnectionCredentials:
    """Leave a field as None on update to keep its current secret."""

    access_key_id: StorageSecret | None = None
    secret_access_key: StorageSecret | None = None
    session_token: StorageSecret | None = None
    r2_parent_token: StorageSecret | None = None
    role_arn: str = ""


@dataclass(frozen=True)
class StorageConnectionSecrets:
    """Names of the Luxor Secrets a connection reads."""

    access_key_id: str = ""
    secret_access_key: str = ""
    session_token: str = ""
    r2_parent_token: str = ""


@dataclass(frozen=True)
class StorageConnection:
    id: str
    workspace_id: str
    name: str
    provider: str
    endpoint: str
    bucket: str
    region: str
    auth_method: str
    role_arn: str = ""
    secrets: StorageConnectionSecrets = StorageConnectionSecrets()
    # "READ_ONLY" or "READ_WRITE"
    default_access: str = ""
    revision: int = 0
    # Subject an AWS role trust policy must match for keyless access.
    oidc_subject_pattern: str = ""
    active_mount_count: int = 0
    default_mount_count: int = 0
    last_tested_at: datetime | None = None
    last_test_reason: str = ""
    # Luxor disabled the connection: it accepts no new mounts and issues no credentials.
    disabled: bool = False
    disabled_at: datetime | None = None


@dataclass(frozen=True)
class StorageConnectionList:
    connections: tuple[StorageConnection, ...]
    # URL to register as an AWS IAM OIDC identity provider; empty when keyless AWS is unavailable.
    oidc_issuer: str = ""
    oidc_audience: str = ""


@dataclass(frozen=True)
class StorageConnectionTest:
    reachable: bool
    reason: str = ""
    message: str = ""


@dataclass(frozen=True)
class StorageMountSpec:
    """Name the connection by id or name; set default_mount_id to change a workspace default.

    None for prefix or access keeps the default mount's value. An empty prefix mounts the whole bucket,
    and access "" uses the connection's default access.
    """

    connection_id: str = ""
    connection_name: str = ""
    prefix: str | None = None
    mount_path: str = ""
    access: str | None = None
    default_mount_id: str = ""


@dataclass(frozen=True)
class StorageMount:
    id: str
    session_id: str
    spec: StorageMountSpec
    connection_name: str = ""
    state: str = ""
    last_error: str = ""


@dataclass(frozen=True)
class StorageDefaultMount:
    connection_id: str
    mount_path: str
    id: str = ""
    prefix: str = ""
    access: str = ""


@dataclass(frozen=True)
class StorageDefaults:
    workspace_id: str
    mounts: tuple[StorageDefaultMount, ...] = ()
    revision: int = 0


class PublicEgressSpec(TypedDict, total=False):
    tcp_ports: Sequence[int]
    udp_ports: Sequence[int]


@dataclass(frozen=True)
class SessionEgressPolicy:
    """Empty allowlists follow the session's tailnet policy when attached; otherwise they are unrestricted."""

    allow_domains: tuple[str, ...] = ()
    allow_cidrs: tuple[str, ...] = ()
    intercept_https: bool = False
    http_rules: tuple[EgressHttpRule, ...] = ()
    # Named workspace egress policies pinned at create; the fields above hold their merged expansion.
    policy_names: tuple[str, ...] = ()
    allowed_ports: tuple[int, ...] = ()
    public_egress: Mapping[str, Sequence[int]] | None = field(default=None, hash=False)

    def __post_init__(self) -> None:
        if self.public_egress is not None:
            ports = {protocol: tuple(values) for protocol, values in self.public_egress.items()}
            object.__setattr__(self, "public_egress", MappingProxyType(ports))


@dataclass(frozen=True)
class EgressPolicy:
    """A named workspace egress policy that sandboxes pin with ``egress_policies``."""

    id: str
    workspace_id: str
    name: str
    revision: int
    # The stored policy; its policy_names is always empty.
    egress: SessionEgressPolicy
    # Sandboxes not yet terminated that pinned this policy.
    active_session_count: int = 0
    created_at: datetime | None = None
    updated_at: datetime | None = None
    deleted_at: datetime | None = None


class TailnetAuthKey:
    __slots__ = ("_value",)

    def __init__(self, value: str) -> None:
        if not value.strip():
            raise ValueError("tailnet auth key is required")
        self._value = value

    def __repr__(self) -> str:
        return "TailnetAuthKey('[REDACTED]')"

    def __str__(self) -> str:
        return "[REDACTED]"

    def _wire_value(self) -> str:
        return self._value


# "tenki_allowlist" is the earlier name of "luxor_allowlist" and selects the same policy.
TailnetExitPolicy = Literal["luxor_allowlist", "tenki_allowlist", "exit_node_managed"]
TailnetEphemeralPausePolicy = Literal["reject", "recreate_on_resume"]
TailnetState = Literal["pending", "joining", "online", "offline", "error", "detached"]
TailnetProvider = Literal["tailscale"]


@dataclass(frozen=True)
class TailnetPort:
    port: int
    protocol: Literal["tcp", "udp"]

    def __post_init__(self) -> None:
        if isinstance(self.port, bool) or not isinstance(self.port, int) or not 1 <= self.port <= 65535:
            raise ValueError("invalid tailnet exposed port")
        if self.protocol not in ("tcp", "udp"):
            raise ValueError("tailnet exposed port protocol must be tcp or udp")


@dataclass(frozen=True)
class TailnetAttachment:
    auth_key: TailnetAuthKey | None = None
    hostname: str = ""
    tags: tuple[str, ...] = ()
    ephemeral: bool = False
    control_url: str = ""
    exit_node: str = ""
    accept_routes: bool = False
    wake_on_connect: bool = False
    expose_ports: tuple[int, ...] = ()
    wait_for_online: bool = False
    exit_policy: TailnetExitPolicy | None = None
    ephemeral_pause_policy: TailnetEphemeralPausePolicy | None = None
    provider: TailnetProvider = "tailscale"
    profile_id: str | None = None
    profile_revision: int = 0
    exposed_ports: tuple[TailnetPort, ...] = ()
    accept_dns: bool | None = None


@dataclass(frozen=True)
class CreateContainerImage:
    """A container image to create a sandbox from, such as ``python:3.12-slim``.

    The first create for an image and size waits while Luxor prepares it, even
    with ``wait=False``; later creates restore it in seconds. ``credential`` is
    the registry credential (or its ID) to pull a private image with; omitted
    uses the workspace's credential for the image's registry, if any.
    ``fail_if_not_ready`` raises ``ContainerImageNotReadyError`` instead of
    waiting; the create still starts preparing the image. ``on_build_event``
    receives the preparation build's events while the create waits.
    """

    ref: str
    credential: Any = None
    fail_if_not_ready: bool = False
    on_build_event: Callable[[TemplateBuildEvent], Any] | None = None


@dataclass(frozen=True)
class TailnetStatus:
    state: TailnetState
    node_id: str = ""
    fqdn: str = ""
    ips: tuple[str, ...] = ()
    tags: tuple[str, ...] = ()
    owner: str = ""
    error: str = ""
    device_retained: bool = False
    provider: str = "tailscale"
    accept_dns: bool | None = None


@dataclass(frozen=True)
class SandboxInfo:
    id: str
    name: str = ""
    state: str = "UNSPECIFIED"
    workspace_id: str = ""
    inbound_enabled: bool = False
    outbound_enabled: bool = False
    cpu_cores: int = 0
    memory_mb: int = 0
    disk_size_gb: int = 0
    timeout_at: datetime | None = None
    pause_expires_at: datetime | None = None
    metadata: Mapping[str, str] = field(default_factory=dict)
    tags: tuple[str, ...] = ()
    egress: SessionEgressPolicy = field(default_factory=SessionEgressPolicy)
    volume_mounts: tuple[VolumeMount, ...] = ()
    sticky: bool = False
    source_registry_image_id: str | None = None
    source_snapshot_id: str | None = None
    source_registry_workspace_id: str | None = None
    source_registry_ref: str | None = None
    source_template_id: str | None = None
    runtime_state: str = "UNSPECIFIED"
    has_runtime_secrets: bool = False
    runtime_error: str | None = None
    idle_timeout_minutes: int | None = None
    last_activity_at: datetime | None = None
    paused_at: datetime | None = None
    pause_snapshot_id: str | None = None
    pause_retention: timedelta | None = None
    last_resume_error: str = ""
    terminal_error: str = ""
    tailnet_status: TailnetStatus | None = None
    # "RESTRICTED" when the platform limits outbound traffic to its allowlist of developer services.
    network_mode: str = "UNSPECIFIED"
    # "NEVER_PURCHASED" when the workspace has not purchased credits; "UNSPECIFIED" unless restricted.
    network_restriction_reason: str = "UNSPECIFIED"
    guest_control_denied: bool = False
    zero_data_retention: bool = False
    # Base image the rootfs descends from, such as "sandbox" or "sandbox-v2".
    base_image_id: str = ""


# Numeric durations use seconds, matching Python timeout and TTL APIs.
@dataclass(frozen=True)
class SessionCPUUsageAverage:
    average_cores: float | None = None
    average_percent: float | None = None
    limit_cores: float = 0
    sample_count: int = 0
    observed_duration: float = 0
    coverage_percent: float = 0
    first_sample_at: datetime | None = None
    last_sample_at: datetime | None = None


@dataclass(frozen=True)
class SessionMemoryUsageAverage:
    average_bytes: float | None = None
    average_percent: float | None = None
    limit_bytes: int = 0
    sample_count: int = 0
    observed_duration: float = 0
    coverage_percent: float = 0
    first_sample_at: datetime | None = None
    last_sample_at: datetime | None = None


@dataclass(frozen=True)
class SessionMetrics:
    session_id: str
    requested_window: float = 0
    window_start: datetime | None = None
    window_end: datetime | None = None
    cpu: SessionCPUUsageAverage = field(default_factory=SessionCPUUsageAverage)
    memory: SessionMemoryUsageAverage = field(default_factory=SessionMemoryUsageAverage)


SessionCostStatus = Literal["UNSPECIFIED", "ACCRUING", "FINAL", "UNAVAILABLE"]
SessionCostItem = Literal["UNSPECIFIED", "CPU", "MEMORY", "DISK", "PAUSED_STORAGE"]
SessionCostUnit = Literal["UNSPECIFIED", "VCPU_SECOND", "GIB_SECOND"]
SessionCostReason = Literal[
    "UNSPECIFIED",
    "AWAITING_METERING",
    "TEMPLATE_BUILD",
    "NOT_BILLED",
    "NEVER_READY",
    "BEFORE_TRACKING",
    "CI_RUNNER_USAGE",
    "USAGE_INCOMPLETE",
    "METERING_MISSING",
]


# Quantities and USD amounts stay decimal strings so no precision is lost.
@dataclass(frozen=True)
class SessionCostLine:
    item: SessionCostItem = "UNSPECIFIED"
    quantity: str = ""
    unit: SessionCostUnit = "UNSPECIFIED"
    amount_usd: str = ""
    started_at: datetime | None = None
    #: None while the cost is still accruing.
    ended_at: datetime | None = None


@dataclass(frozen=True)
class SessionCost:
    """What a session has cost so far, at list price before credits."""

    session_id: str
    status: SessionCostStatus = "UNSPECIFIED"
    #: None while accruing with nothing metered yet; "0" means nothing was billed.
    total_usd: str | None = None
    lines: tuple[SessionCostLine, ...] = ()
    #: Usage up to this time is counted; None until the first metering tick.
    as_of: datetime | None = None
    billed_running_seconds: int = 0
    billed_paused_seconds: int = 0
    #: Why the cost has this status or is zero; "UNSPECIFIED" from an older server, or for a metered cost
    #: that needs no explanation.
    reason: SessionCostReason = "UNSPECIFIED"


@dataclass(frozen=True)
class SessionCostBatch:
    costs: tuple[SessionCost, ...] = ()
    #: Requested sessions that do not exist in the workspace.
    missing_session_ids: tuple[str, ...] = ()


@dataclass(frozen=True)
class ExposedPort:
    port: int
    url: str
    expires_at: datetime | None = None
    preview_url_id: str = ""
    slug: str = ""
    # Whether this exposure uses the workspace wildcard domain scheme.
    wildcard: bool = False
    # Readiness of the backing workspace wildcard certificate:
    # UNSPECIFIED / PENDING / READY / FAILED / DISABLED.
    wildcard_status: str = "UNSPECIFIED"
    # Actionable reason when wildcard_status is FAILED; empty otherwise.
    wildcard_status_reason: str = ""


@dataclass(frozen=True)
class PreviewUrl:
    id: str
    workspace_id: str
    owner_id: str
    slug: str
    token: str
    url: str
    session_id: str | None = None
    port: int | None = None
    created_at: datetime | None = None
    updated_at: datetime | None = None
    last_accessed_at: datetime | None = None
    # Whether this preview URL uses the workspace wildcard domain scheme.
    wildcard: bool = False
    # Readiness of the workspace wildcard domain backing this preview URL;
    # meaningful only when wildcard is True. One of UNSPECIFIED, PENDING,
    # READY, FAILED, DISABLED.
    wildcard_status: str = "UNSPECIFIED"
    # Actionable reason when wildcard_status is FAILED; empty otherwise.
    wildcard_status_reason: str = ""
    # Deadline after which the URL stops serving; None means it does not expire.
    expires_at: datetime | None = None


@dataclass(frozen=True)
class FileInfo:
    path: str
    size: int
    mode: int
    is_dir: bool
    modified_unix_ns: int
    is_symlink: bool = False
    symlink_target: str = ""


@dataclass(frozen=True)
class VolumeAttachment:
    id: str
    volume_id: str
    session_id: str
    mount_path: str
    read_only: bool
    state: str


@dataclass(frozen=True)
class Volume:
    id: str
    workspace_id: str
    name: str
    size_bytes: int
    state: str
    tags: tuple[str, ...] = ()
    active_attachments: tuple["VolumeAttachment", ...] = ()

    def is_deletable(self) -> bool:
        return self.state == "AVAILABLE" and len(self.active_attachments) == 0


@dataclass(frozen=True)
class Snapshot:
    id: str
    session_id: str
    state: str
    name: str | None = None
    workspace_id: str | None = None
    size_bytes: int = 0
    # May be 0 until durability_state is DURABLE.
    compressed_bytes: int = 0
    memory_bytes: int = 0
    base_image_id: str = ""
    created_at: datetime | None = None
    expires_at: datetime | None = None
    tags: tuple[str, ...] = ()
    failure_reason: str = ""
    type: str = "UNSPECIFIED"
    durability_state: str = "UNSPECIFIED"
    cpu_cores: int = 0
    memory_mb: int = 0
    disk_size_gb: int = 0
    raw_image_available: bool = False
    has_runtime_secrets: bool = False
    # Last upload error; it can be set while durability_state is still DURABLE_CEPH.
    propagation_error: str = ""


@dataclass(frozen=True)
class SnapshotDownloadURL:
    url: str
    expires_at: datetime | None = None


@dataclass(frozen=True)
class IdentityWorkspace:
    id: str
    name: str


@dataclass(frozen=True)
class Identity:
    owner_type: str
    owner_id: str
    workspaces: tuple["IdentityWorkspace", ...] = ()


@dataclass(frozen=True)
class CIRunnerSize:
    """A Linux x64 runner size a Luxor CI job can run on."""

    runs_on_label: str
    cpu: int
    memory_gib: int
    usd_per_minute: str = ""


@dataclass(frozen=True)
class CIRunnerSizes:
    """The sizes Luxor CI can run for a workspace, within its job-size limits, smallest first."""

    sizes: tuple["CIRunnerSize", ...] = ()
    default_runs_on_label: str = ""


@dataclass(frozen=True)
class TemplateResources:
    cpu_cores: int = 0
    memory_mb: int = 0
    disk_size_gb: int = 0


@dataclass(frozen=True)
class TemplateBuildStepReference:
    index: int
    kind: str
    label: str
    name: str | None = None
    # The user a run step ran as; None for the image's account.
    user: str | None = None


@dataclass(frozen=True)
class TemplateBuildLogEvent:
    type: Literal["log"]
    timestamp: datetime | None
    phase: str
    stream: Literal["stdout", "stderr", "system"]
    data: str
    step: TemplateBuildStepReference | None = None


@dataclass(frozen=True)
class TemplateBuildProgressEvent:
    type: Literal["progress"]
    timestamp: datetime | None
    phase: str
    state: Literal["unspecified", "started", "completed", "failed"]
    step: TemplateBuildStepReference | None = None
    message: str | None = None


TemplateBuildEvent = TemplateBuildLogEvent | TemplateBuildProgressEvent


@dataclass(frozen=True)
class TemplateBuildProvenance:
    requested_git_ref: str | None = None
    resolved_git_commit_sha: str | None = None
    build_secret_keys: tuple[str, ...] = ()
    # The default user the build recorded for sessions from its image.
    default_user: str | None = None
    # Normalized container image reference, e.g. index.docker.io/library/ubuntu:24.04.
    container_image_ref: str | None = None
    # linux/amd64 manifest digest the build pulled for container_image_ref.
    container_image_digest: str | None = None


@dataclass(frozen=True)
class TemplateBuildFailure:
    code: str
    message: str
    step: TemplateBuildStepReference | None = None


@dataclass(frozen=True)
class Image:
    """Private registry image produced by a successful template build.

    ``ref`` is the untagged image ref (tracks the latest eligible build);
    ``digest_ref`` pins this exact build (``name@sha256:...``). This is the
    normal sandbox launch source: ``client.create(image=build.image)``.
    """

    ref: str
    digest: str | None = None
    digest_ref: str | None = None
    name: str = ""
    registry_image_id: str = ""
    workspace_id: str = ""


@dataclass(frozen=True)
class TemplateBuild:
    id: str
    template_id: str
    state: str
    version: int = 0
    error: str | None = None
    snapshot_id: str | None = None
    session_id: str | None = None
    spec: "TemplateSpec | None" = None
    spec_hash: str | None = None
    image: Image | None = None
    events: tuple[TemplateBuildEvent, ...] = ()
    provenance: TemplateBuildProvenance | None = None
    failure: TemplateBuildFailure | None = None
    # Returned by the build call that started this build.
    warnings: tuple[SandboxWarning, ...] = ()


@dataclass(frozen=True)
class Template:
    id: str
    workspace_id: str
    name: str
    base_image_id: str = ""
    setup_script: str = ""
    start_cmd: str | None = None
    env: Mapping[str, str] = field(default_factory=dict)
    resources: TemplateResources | None = None
    latest_build: TemplateBuild | None = None
    tags: tuple[str, ...] = ()
    visibility: str = "UNSPECIFIED"
    definition_mode: str = "UNSPECIFIED"
    parent_workspace_id: str = ""
    spec: "TemplateSpec | None" = None
    spec_hash: str | None = None
    # Returned by the create or update call that produced this value.
    warnings: tuple[SandboxWarning, ...] = ()


@dataclass(frozen=True)
class TemplateContextArchive:
    """An uploaded build context, reusable by its SHA-256 until it expires."""

    sha256: str
    workspace_id: str
    size_bytes: int
    created_at: datetime | None = None
    expires_at: datetime | None = None
    # False when the workspace already had this archive and no bytes were sent.
    uploaded: bool = False


@dataclass(frozen=True)
class RegistryTag:
    id: str
    image_id: str
    tag: str
    snapshot_id: str
    ref: str
    updated_at: datetime | None = None


@dataclass(frozen=True)
class RegistryImage:
    id: str
    workspace_id: str
    workspace_slug: str
    name: str
    kind: str = "UNSPECIFIED"
    visibility: str = "UNSPECIFIED"
    title: str | None = None
    description: str | None = None
    labels: tuple[str, ...] = ()
    source_template_id: str | None = None
    source_snapshot_id: str | None = None
    tags: tuple["RegistryTag", ...] = ()
    created_at: datetime | None = None
    updated_at: datetime | None = None
    changes_not_yet_published: bool = False


@dataclass(frozen=True)
class RegistryImageSummary:
    id: str
    workspace_id: str
    workspace_slug: str
    name: str
    kind: str = "UNSPECIFIED"
    visibility: str = "UNSPECIFIED"
    labels: tuple[str, ...] = ()
    tags: tuple["RegistryTag", ...] = ()
    latest_snapshot_id: str | None = None
    latest_ref: str = ""
    updated_at: datetime | None = None
    changes_not_yet_published: bool = False


@dataclass(frozen=True)
class RegistryImageDetail:
    image: "RegistryImage"
    resolved_snapshot_id: str | None = None
    resolved_ref: str | None = None
    workspace_active: bool = False
    tombstoned: bool = False
    masked_env_var_keys: tuple[str, ...] = ()
    metadata: Mapping[str, str] = field(default_factory=dict)
    env_vars: Mapping[str, str] = field(default_factory=dict)
    runtime_secret_env: Mapping[str,str] = field(default_factory=dict)
    runtime_secret_policies: tuple[str, ...] = ()
    runtime_secret_files: tuple[RuntimeSecretFile,...] = ()
    runtime_variable_env: Mapping[str, str] = field(default_factory=dict)


@dataclass(frozen=True)
class ResolvedRegistryRef:
    image_id: str
    owning_workspace_id: str
    owning_workspace_slug: str
    image_name: str
    tag: str | None = None
    snapshot_id: str | None = None
    kind: str = "UNSPECIFIED"
    visibility: str = "UNSPECIFIED"


@dataclass(frozen=True)
class RegistryShareGrant:
    id: str
    image_id: str
    owner_workspace_id: str
    target_workspace_id: str
    current_snapshot_id: str
    accepted_at: datetime | None = None
    revoked_at: datetime | None = None
    granted_via_token_id: str | None = None
    accepted_by: str | None = None
    follow_mode: str = ""
    follow_tag: str | None = None


@dataclass(frozen=True)
class RegistryShareResult:
    image: RegistryImage | None = None
    current_snapshot_id: str = ""
    digest_ref: str = ""
    grant: RegistryShareGrant | None = None


@dataclass(frozen=True)
class RegistryVersionDeleteResult:
    image_id: str
    snapshot_id: str


@dataclass(frozen=True)
class RegistryListResult:
    images: tuple["RegistryImageSummary", ...] = ()
    next_cursor: str = ""


@dataclass(frozen=True)
class SSHCert:
    ssh_cert: str
    ca_pub: str
    expires_at: datetime | None = None
    cert_serial: str = ""
    #: Whether the client should verify the gateway host certificate against
    #: ``ca_pub``. False on engines that predate the field.
    pin_host_key: bool = False


@dataclass(frozen=True)
class TunnelTermination:
    reason: str
    message: str = ""


@dataclass(frozen=True)
class TemplateBaseImageDefaults:
    """What a template that names no spec version and no base gets.

    ``git_workdir`` is the default checkout directory of a template with a Git context.
    """

    base_image_version: str
    base_image_id: str
    spec_version: str
    user: str
    workdir: str
    git_workdir: str


@dataclass(frozen=True)
class BaseImageDefaults:
    """What a sandbox in a workspace gets when its request names no base.

    ``base_image_version`` is ``"v1"`` or ``"v2"``; ``user`` and ``workdir`` are the
    guest account and its home directory. ``available_base_image_versions`` is for
    pickers; the server still decides. ``template`` is what a template that names no
    base gets, which can differ from the sandbox base.
    """

    workspace_id: str
    base_image_version: str
    base_image_id: str
    user: str
    workdir: str
    template: TemplateBaseImageDefaults
    available_base_image_versions: tuple[str, ...] = ()
    warnings: tuple[SandboxWarning, ...] = ()


@dataclass(frozen=True)
class WorkspaceUsageLimit:
    """One usage dimension for a workspace (e.g. concurrent vCPUs, storage).

    ``current`` counts resources holding live VMs (paused sessions excluded,
    matching how the concurrency quota is enforced on create); ``max`` is the
    effective limit, or ``None`` when unlimited / not set.

    Concurrent compute is reported as ``max_concurrent_vcpus`` (a count) and
    ``max_concurrent_memory`` (bytes) when the workspace has those limits.
    ``max_concurrent_jobs`` is still returned for older clients; prefer the
    compute entries.
    """

    key: str
    label: str
    unit: str  # "count" | "bytes" | "unspecified"
    current: int
    max: int | None = None
    help_text: str = ""
