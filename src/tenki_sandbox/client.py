from __future__ import annotations

from .github_token import github_injection_credentials, github_injection_env
from ._compatibility import cleanup_unsupported_public_egress
from ._compatibility import cleanup_unacknowledged_session

import itertools
import time
import warnings
from typing import Sequence

from ._convert import (
    ci_runner_sizes,
    inline_egress_policy_proto,
    identity,
    public_egress_acknowledged,
    sandbox_info,
    session_cost,
    session_costs,
    session_metrics,
    workspace_usage_limit,
    base_image_defaults,
)
from ._pagination import advance_page_token
from ._pb import pb
from ._resource_validation import validate_create_resources
from ._time import duration
from ._transport import (
    CHANNEL_OPTIONS,
    GrpcConfig,
    GrpcSandboxRPC,
    resolve_auth_token,
    resolve_base_url,
    read_env,
    resolve_gateway_url,
)
from .constants import DEFAULT_UPLOAD_IDLE_TIMEOUT, DEFAULT_UPLOAD_RETRIES, GATEWAY_URL_ENVS
from ._upload import UploadOptions
from .data_plane import warm_data_plane_endpoints
from .errors import (
    ContainerImageNotReadyError,
    ContainerImageWaitTimeoutError,
    _TemplateBuildWaitTimeout,
    TemplateRuntimeFailedError,
    WaitReadyFailedError,
    map_rpc_error,
)
from .injection_credentials import (
    InjectionCredentialInput,
    InjectionCredentialMetadata,
    injection_input,
    injection_metadata,
    safe_injection_error,
)
from .models import (
    BaseImageDefaults,
    PublicEgressSpec,
    CIRunnerSizes,
    EgressHttpRule,
    Identity,
    CreateContainerImage,
    Image,
    SessionCost,
    SessionCostBatch,
    SessionMetrics,
    TailnetAttachment,
    TailnetAuthKey,
    Template,
    WorkspaceUsageLimit,
    StorageMountSpec,
)
from .preview_url import PreviewUrls
from .registry import Registry
from .registry_credentials import RegistryCredentials
from .egress_policies import EgressPolicies
from . import _storage
from .resources import Snapshots, StorageConnections, Templates, Volumes
from .sandbox import Sandbox
from .secret_files import RuntimeSecretFile, valid_secret_files
from .template_spec import TemplateSpec, _resource_id, well_formed_base
from .warning import (
    WarningHandler,
    default_warning_handler,
    emit_warnings,
    sandbox_warnings_from_proto,
)


class Client:
    # Keep the credential out of vars(client) while preserving public string access.
    __slots__ = ("auth_token", "__dict__", "__weakref__")

    def __init__(
        self,
        *,
        auth_token: str | None = None,
        api_key: str | None = None,
        base_url: str | None = None,
        gateway_url: str | None = None,
        timeout: float | None = None,
        upload_idle_timeout: float = DEFAULT_UPLOAD_IDLE_TIMEOUT,
        upload_retries: int = DEFAULT_UPLOAD_RETRIES,
        warning_handler: WarningHandler | None = default_warning_handler,
        auto_resume: bool = True,
        rpc=None,
    ) -> None:
        self._upload_options = UploadOptions(upload_idle_timeout, upload_retries)
        self.base_url = resolve_base_url(base_url)
        self.gateway_url = resolve_gateway_url(gateway_url, self.base_url)
        self._gateway_explicit = bool((gateway_url or read_env(GATEWAY_URL_ENVS)).strip())
        self.auth_token = (
            resolve_auth_token(auth_token, api_key)
            if rpc is None or auth_token is not None or api_key is not None
            else "tk_test"
        )
        self._rpc = rpc or GrpcSandboxRPC(
            GrpcConfig(
                base_url=self.base_url,
                auth_token=self.auth_token,
                timeout=timeout,
                # Same HTTP/2 keepalive as the Go and TypeScript clients.
                channel_options=CHANNEL_OPTIONS,
            )
        )
        self._warning_handler = warning_handler
        self._auto_resume = auto_resume
        self.preview_urls = PreviewUrls(self._rpc)
        self.volumes = Volumes(self._rpc)
        self.egress_policies = EgressPolicies(self._rpc)
        self.storage_connections = StorageConnections(self._rpc)
        self.snapshots = Snapshots(self._rpc)
        self.templates = Templates(self._rpc, warning_handler=warning_handler)
        self.registry = Registry(self._rpc)
        self.registry_credentials = RegistryCredentials(self._rpc)

    def __repr__(self) -> str:
        return f"Client(base_url={self.base_url!r}, auth_token='[REDACTED]')"

    def close(self) -> None:
        close = getattr(self._rpc, "close", None)
        if callable(close):
            close()

    def __enter__(self) -> "Client":
        return self

    def __exit__(self, exc_type, exc, tb) -> None:
        self.close()

    def create(
        self,
        *,
        workspace_id: str | None = None,
        name: str | None = None,
        wait: bool = True,
        timeout: float | None = None,
        allow_inbound: bool = True,
        allow_outbound: bool = True,
        allow_domains: list[str] | None = None,
        allow_cidrs: list[str] | None = None,
        intercept_https: bool = False,
        allowed_ports: list[int] | None = None,
        public_egress: PublicEgressSpec | None = None,
        http_rules: list[EgressHttpRule] | None = None,
        egress_policies: list[str] | None = None,
        max_duration: float | int | object | None = None,
        idle_timeout_minutes: int | None = None,
        pause_retention: float | int | object | None = None,
        cpu_cores: int | None = None,
        memory_mb: int | None = None,
        disk_size_gb: int | None = None,
        metadata: dict[str, str] | None = None,
        tags: list[str] | None = None,
        env: dict[str, str] | None = None,
        ssh_authorized_keys: list[str] | None = None,
        snapshot_id: str | None = None,
        image: str | Image | None = None,
        container_image: str | CreateContainerImage | None = None,
        from_template_spec: str | Template | None = None,
        from_base_image: str | None = None,
        setup_env: dict[str, str] | None = None,
        setup_secrets: dict[str, str] | None = None,
        direct_runtime: TemplateSpec | None = None,
        secret_files: list[RuntimeSecretFile] | None = None,
        secret_overrides: dict[str, str] | None = None,
        secret_policies: list[str] | None = None,
        enable_opencode: bool = False,
        clone_repo_url: str | None = None,
        volumes: list[dict | tuple] | None = None,
        storage_mounts: list[StorageMountSpec | dict] | None = None,
        disable_storage_defaults: bool = False,
        excluded_default_mount_ids: list[str] | None = None,
        github_token: str | None = None,
        github_token_injection: bool = False,
        sticky: bool = False,
        wait_for_runtime: bool = False,
        tailnet: TailnetAttachment | None = None,
        disable_tailnet: bool = False,
        _owns_client: bool = False,
    ) -> Sandbox:
        """Create a sandbox.

        ``cpu_cores`` is 1-128 and ``memory_mb`` is 256-524288 MiB and must be even;
        the workspace's size limit may be lower.
        ``disk_size_gb`` is 5-100 GiB: a create with no ``image``, ``snapshot_id`` or
        ``from_template_spec`` defaults to 5, while one with a source inherits
        that source's disk unless this is set.
        ``from_base_image`` boots from a base such as ``"v2"``; without it the
        server's default base applies. It cannot be combined with ``image``,
        ``container_image``, ``snapshot_id`` or ``from_template_spec``.
        ``tags`` holds at most 20 tags. Each is trimmed and lowercased, then must be
        at most 32 characters of ``a-z``, ``0-9``, ``_``, ``:``, ``.`` or ``-``,
        starting with a letter or digit.

        ``allow_domains``/``allow_cidrs`` restrict outbound access; both are
        ignored when ``allow_outbound`` is false. An ``allow_domains`` entry is
        an exact host, ``*.example.com`` (one subdomain label) or
        ``**.example.com`` (any depth); neither wildcard matches the bare
        parent. ``intercept_https`` (requires
        ``allow_domains``) terminates HTTPS at the egress proxy so each request's
        Host must match the TLS server name; ``http_rules`` (requires
        ``intercept_https``) refuses with 403 any HTTP request on ports 80 and
        443 that matches none of the rules. ``egress_policies`` pins named
        workspace egress policies that the server merges with these options.

        ``container_image`` creates from a container image such as
        ``python:3.12-slim`` (a ``str`` or ``CreateContainerImage``). The first
        create for an image and size waits while Luxor prepares it, even with
        ``wait=False``; later creates restore it in seconds. A positive
        timeout also bounds image preparation across retries.

        ``idle_timeout_minutes`` is deprecated and ignored: sandboxes do not
        auto-pause on idle.

        ``pause_retention`` is how long a paused session is kept resumable. It
        must be at most the workspace's pause retention limit, which is also
        the default when unset or not positive; a larger value is rejected.
        """
        sandbox, _ = self._create(
            None,
            workspace_id=workspace_id,
            name=name,
            wait=wait,
            timeout=timeout,
            allow_inbound=allow_inbound,
            allow_outbound=allow_outbound,
            allow_domains=allow_domains,
            allow_cidrs=allow_cidrs,
            intercept_https=intercept_https,
            allowed_ports=allowed_ports,
            public_egress=public_egress,
            http_rules=http_rules,
            egress_policies=egress_policies,
            max_duration=max_duration,
            idle_timeout_minutes=idle_timeout_minutes,
            pause_retention=pause_retention,
            cpu_cores=cpu_cores,
            memory_mb=memory_mb,
            disk_size_gb=disk_size_gb,
            metadata=metadata,
            tags=tags,
            env=env,
            ssh_authorized_keys=ssh_authorized_keys,
            snapshot_id=snapshot_id,
            image=image,
            container_image=container_image,
            from_template_spec=from_template_spec,
            from_base_image=from_base_image,
            setup_env=setup_env,
            setup_secrets=setup_secrets,
            direct_runtime=direct_runtime,
            secret_files=secret_files,
            secret_overrides=secret_overrides,
            secret_policies=secret_policies,
            enable_opencode=enable_opencode,
            clone_repo_url=clone_repo_url,
            volumes=volumes,
            storage_mounts=storage_mounts,
            disable_storage_defaults=disable_storage_defaults,
            excluded_default_mount_ids=excluded_default_mount_ids,
            github_token=github_token,
            github_token_injection=github_token_injection,
            sticky=sticky,
            wait_for_runtime=wait_for_runtime,
            tailnet=tailnet,
            disable_tailnet=disable_tailnet,
            _owns_client=_owns_client,
        )
        return sandbox

    def create_with_injection_credentials(
        self,
        credentials: list[InjectionCredentialInput],
        *,
        workspace_id: str | None = None,
        name: str | None = None,
        wait: bool = True,
        timeout: float | None = None,
        allow_inbound: bool = True,
        allow_outbound: bool = True,
        allow_domains: list[str] | None = None,
        allow_cidrs: list[str] | None = None,
        intercept_https: bool = False,
        allowed_ports: list[int] | None = None,
        public_egress: PublicEgressSpec | None = None,
        http_rules: list[EgressHttpRule] | None = None,
        egress_policies: list[str] | None = None,
        max_duration: float | int | object | None = None,
        idle_timeout_minutes: int | None = None,
        pause_retention: float | int | object | None = None,
        cpu_cores: int | None = None,
        memory_mb: int | None = None,
        disk_size_gb: int | None = None,
        metadata: dict[str, str] | None = None,
        tags: list[str] | None = None,
        env: dict[str, str] | None = None,
        ssh_authorized_keys: list[str] | None = None,
        snapshot_id: str | None = None,
        image: str | Image | None = None,
        container_image: str | CreateContainerImage | None = None,
        from_template_spec: str | Template | None = None,
        from_base_image: str | None = None,
        setup_env: dict[str, str] | None = None,
        setup_secrets: dict[str, str] | None = None,
        direct_runtime: TemplateSpec | None = None,
        secret_files: list[RuntimeSecretFile] | None = None,
        secret_overrides: dict[str, str] | None = None,
        secret_policies: list[str] | None = None,
        enable_opencode: bool = False,
        clone_repo_url: str | None = None,
        volumes: list[dict | tuple] | None = None,
        storage_mounts: list[StorageMountSpec | dict] | None = None,
        disable_storage_defaults: bool = False,
        excluded_default_mount_ids: list[str] | None = None,
        github_token: str | None = None,
        github_token_injection: bool = False,
        sticky: bool = False,
        wait_for_runtime: bool = False,
        tailnet: TailnetAttachment | None = None,
        disable_tailnet: bool = False,
        _owns_client: bool = False,
    ) -> tuple[Sandbox, list[InjectionCredentialMetadata]]:
        if credentials is None:
            raise TypeError("credentials must be a list")
        return self._create(
            credentials,
            workspace_id=workspace_id,
            name=name,
            wait=wait,
            timeout=timeout,
            allow_inbound=allow_inbound,
            allow_outbound=allow_outbound,
            allow_domains=allow_domains,
            allow_cidrs=allow_cidrs,
            intercept_https=intercept_https,
            allowed_ports=allowed_ports,
            public_egress=public_egress,
            http_rules=http_rules,
            egress_policies=egress_policies,
            max_duration=max_duration,
            idle_timeout_minutes=idle_timeout_minutes,
            pause_retention=pause_retention,
            cpu_cores=cpu_cores,
            memory_mb=memory_mb,
            disk_size_gb=disk_size_gb,
            metadata=metadata,
            tags=tags,
            env=env,
            ssh_authorized_keys=ssh_authorized_keys,
            snapshot_id=snapshot_id,
            image=image,
            container_image=container_image,
            from_template_spec=from_template_spec,
            from_base_image=from_base_image,
            setup_env=setup_env,
            setup_secrets=setup_secrets,
            direct_runtime=direct_runtime,
            secret_files=secret_files,
            secret_overrides=secret_overrides,
            secret_policies=secret_policies,
            enable_opencode=enable_opencode,
            clone_repo_url=clone_repo_url,
            volumes=volumes,
            storage_mounts=storage_mounts,
            disable_storage_defaults=disable_storage_defaults,
            excluded_default_mount_ids=excluded_default_mount_ids,
            github_token=github_token,
            github_token_injection=github_token_injection,
            sticky=sticky,
            wait_for_runtime=wait_for_runtime,
            tailnet=tailnet,
            disable_tailnet=disable_tailnet,
            _owns_client=_owns_client,
        )

    def _create(
        self,
        credentials: list[InjectionCredentialInput] | None,
        *,
        workspace_id: str | None = None,
        name: str | None = None,
        wait: bool = True,
        timeout: float | None = None,
        allow_inbound: bool = True,
        allow_outbound: bool = True,
        allow_domains: list[str] | None = None,
        allow_cidrs: list[str] | None = None,
        intercept_https: bool = False,
        allowed_ports: list[int] | None = None,
        public_egress: PublicEgressSpec | None = None,
        http_rules: list[EgressHttpRule] | None = None,
        egress_policies: list[str] | None = None,
        max_duration: float | int | object | None = None,
        idle_timeout_minutes: int | None = None,
        pause_retention: float | int | object | None = None,
        cpu_cores: int | None = None,
        memory_mb: int | None = None,
        disk_size_gb: int | None = None,
        metadata: dict[str, str] | None = None,
        tags: list[str] | None = None,
        env: dict[str, str] | None = None,
        ssh_authorized_keys: list[str] | None = None,
        snapshot_id: str | None = None,
        image: str | Image | None = None,
        container_image: str | CreateContainerImage | None = None,
        from_template_spec: str | Template | None = None,
        from_base_image: str | None = None,
        setup_env: dict[str, str] | None = None,
        setup_secrets: dict[str, str] | None = None,
        direct_runtime: TemplateSpec | None = None,
        secret_files: list[RuntimeSecretFile] | None = None,
        secret_overrides: dict[str, str] | None = None,
        secret_policies: list[str] | None = None,
        enable_opencode: bool = False,
        clone_repo_url: str | None = None,
        volumes: list[dict | tuple] | None = None,
        storage_mounts: list[StorageMountSpec | dict] | None = None,
        disable_storage_defaults: bool = False,
        excluded_default_mount_ids: list[str] | None = None,
        github_token: str | None = None,
        github_token_injection: bool = False,
        sticky: bool = False,
        wait_for_runtime: bool = False,
        tailnet: TailnetAttachment | None = None,
        disable_tailnet: bool = False,
        _owns_client: bool = False,
    ) -> tuple[Sandbox, list[InjectionCredentialMetadata]]:
        req = build_create_session_request(
            workspace_id=workspace_id,
            name=name,
            allow_inbound=allow_inbound,
            allow_outbound=allow_outbound,
            allow_domains=allow_domains,
            allow_cidrs=allow_cidrs,
            intercept_https=intercept_https,
            allowed_ports=allowed_ports,
            public_egress=public_egress,
            http_rules=http_rules,
            egress_policies=egress_policies,
            max_duration=max_duration,
            idle_timeout_minutes=idle_timeout_minutes,
            pause_retention=pause_retention,
            cpu_cores=cpu_cores,
            memory_mb=memory_mb,
            disk_size_gb=disk_size_gb,
            metadata=metadata,
            tags=tags,
            env=env,
            ssh_authorized_keys=ssh_authorized_keys,
            snapshot_id=snapshot_id,
            image=image,
            container_image=container_image,
            from_template_spec=from_template_spec,
            from_base_image=from_base_image,
            setup_env=setup_env,
            setup_secrets=setup_secrets,
            direct_runtime=direct_runtime,
            secret_files=secret_files,
            secret_overrides=secret_overrides,
            secret_policies=secret_policies,
            enable_opencode=enable_opencode,
            clone_repo_url=clone_repo_url,
            volumes=volumes,
            storage_mounts=storage_mounts,
            disable_storage_defaults=disable_storage_defaults,
            excluded_default_mount_ids=excluded_default_mount_ids,
            github_token=github_token,
            sticky=sticky,
            wait_for_runtime=wait_for_runtime,
            tailnet=tailnet,
            disable_tailnet=disable_tailnet,
            wait_ready=wait and wait_for_runtime,
        )

        if github_token_injection:
            inputs = github_injection_credentials(github_token or "")
            if clone_repo_url:
                raise ValueError("GitHub token injection requires cloning after creation")
            github_injection_env(req.env)
            if any(target in req.env for target in req.runtime.secret_env):
                raise ValueError("secret target conflicts with session environment")
            credentials = [*(credentials or []), *inputs]

        credential_request = None if credentials is None else pb.CreateSessionWithInjectionCredentialsRequest(
            session=req, credentials=[injection_input(item) for item in credentials],
        )
        image_deadline = time.monotonic() + timeout if container_image and timeout is not None and timeout > 0 else None
        for attempt in itertools.count(1):
            try:
                credential_metadata = []
                if credentials is None:
                    if public_egress is not None:
                        resp = self._rpc.create_session_with_public_egress(pb.CreateSessionWithPublicEgressRequest(request=req)).response
                    else:
                        resp = self._rpc.create_session(req)
                else:
                    result = self._rpc.create_session_with_injection_credentials(
                        credential_request
                    )
                    resp = result.created
                    credential_metadata = [injection_metadata(item) for item in result.credentials]
                break
            except Exception as err:
                pending_build_id = _container_image_build_to_await(container_image, attempt, err)
                if pending_build_id:
                    try:
                        self.templates.wait_build(
                            pending_build_id,
                            timeout=_container_image_wait_timeout(image_deadline),
                            on_event=container_image.on_build_event if isinstance(container_image, CreateContainerImage) else None,
                        )
                    except _TemplateBuildWaitTimeout:
                        raise ContainerImageWaitTimeoutError("Image preparation timed out") from None
                    continue
                mapped = map_rpc_error(err) if credentials is None else safe_injection_error(err)
                if isinstance(mapped, TemplateRuntimeFailedError) and mapped.sandbox is not None:
                    if credentials is not None:
                        mapped.credentials = credential_metadata
                    session = mapped.sandbox
                    if session.id and not public_egress_acknowledged(public_egress, session.egress.public_egress):
                        try:
                            cleanup_unsupported_public_egress(self._rpc, session.id)
                        except Exception as cleanup_error:
                            if credentials is not None:
                                cleanup_error.credentials = credential_metadata
                                raise cleanup_error from mapped
                            raise
                if credentials is not None:
                    raise mapped from None
                raise mapped from err

        if any(
            (port.port, port.protocol) not in {(accepted.port, accepted.protocol) for accepted in resp.session.tailnet_status.exposed_ports}
            for port in req.tailnet.exposed_ports
        ):
            try:
                cleanup_unacknowledged_session(self._rpc, resp.session.id)
            except Exception as err:
                raise RuntimeError(f"sandbox {resp.session.id}: server did not acknowledge tailnet exposed ports; cleanup failed") from err
            raise RuntimeError("server does not support requested tailnet exposed ports; session terminated")

        if tailnet is not None and tailnet.accept_dns is not None:
            status = resp.session.tailnet_status
            if not status.HasField("accept_dns") or status.accept_dns != tailnet.accept_dns:
                error = RuntimeError("API did not acknowledge managed tailnet DNS configuration")
                try:
                    cleanup_unacknowledged_session(self._rpc, resp.session.id)
                except Exception as cleanup_error:
                    raise error from cleanup_error
                raise error

        info = sandbox_info(resp.session)
        if not public_egress_acknowledged(public_egress, info.egress.public_egress):
            try:
                cleanup_unsupported_public_egress(self._rpc, resp.session.id)
            except Exception as cleanup_error:
                if credentials is not None:
                    cleanup_error.credentials = credential_metadata
                raise

        warm_data_plane_endpoints(resp.data_plane_warm_endpoints)
        warnings = sandbox_warnings_from_proto(resp.warnings)
        sandbox = Sandbox(
            self,
            info,
            warnings=warnings,
            owns_client=_owns_client,
            data_plane_endpoint=resp.data_plane_endpoint,
            data_plane_credential=resp.credential if resp.HasField("credential") else None,
            data_plane_route_status=resp.route_status,
        )
        emit_warnings(
            warnings, self._warning_handler, stacklevel=6 if _owns_client else 5
        )
        if wait and sandbox.state != "RUNNING":
            try:
                sandbox.wait_ready(_create_wait_timeout(timeout, from_template_spec))
            except Exception as err:
                if sandbox.state in {"TERMINATING", "TERMINATED"}:
                    raise
                failure = WaitReadyFailedError(
                    f"sandbox {sandbox.id} created but not ready within wait budget",
                    sandbox,
                )
                if credentials is not None:
                    failure.credentials = credential_metadata
                raise failure from err
        return sandbox, credential_metadata

    def get(self, sandbox_id: str) -> Sandbox:
        try:
            resp = self._rpc.get_session(pb.GetSessionRequest(session_id=sandbox_id))
            return Sandbox(
                self,
                sandbox_info(resp.session),
            )
        except Exception as err:
            raise map_rpc_error(err) from err

    def get_session_metrics(
        self, sandbox_id: str, *, window: float | int | object | None = None
    ) -> SessionMetrics:
        req = pb.GetSessionMetricsRequest(session_id=sandbox_id)
        if window is not None:
            req.window.CopyFrom(duration(window))
        try:
            return session_metrics(self._rpc.get_session_metrics(req))
        except Exception as err:
            raise map_rpc_error(err) from err

    def get_session_cost(self, sandbox_id: str) -> SessionCost:
        try:
            resp = self._rpc.get_session_cost(pb.GetSessionCostRequest(session_id=sandbox_id.strip()))
            return session_cost(resp.cost)
        except Exception as err:
            raise map_rpc_error(err) from err

    def batch_get_session_costs(
        self, sandbox_ids: Sequence[str], *, workspace_id: str | None = None
    ) -> SessionCostBatch:
        """Costs of up to 100 sessions in one workspace, the caller's by default."""
        if isinstance(sandbox_ids, str):
            raise TypeError("sandbox_ids must be a sequence of IDs, not a single string")
        req = pb.BatchGetSessionCostsRequest(
            session_ids=[sandbox_id.strip() for sandbox_id in sandbox_ids]
        )
        if workspace_id and workspace_id.strip():
            req.workspace_id = workspace_id.strip()
        try:
            return session_costs(self._rpc.batch_get_session_costs(req))
        except Exception as err:
            raise map_rpc_error(err) from err

    def list(
        self,
        *,
        workspace_id: str | None = None,
        tags: list[str] | None = None,
        sticky: bool | None = None,
        include_terminated: bool = False,
    ) -> list[Sandbox]:
        try:
            sandboxes: list[Sandbox] = []
            page_token = ""
            while True:
                req = pb.ListWorkspaceSandboxesRequest(
                    page_size=100,
                    page_token=page_token,
                    tags=_normalize_tags(tags or []),
                    include_terminated=include_terminated,
                )
                if workspace_id and workspace_id.strip():
                    req.workspace_id = workspace_id.strip()
                if sticky is not None:
                    req.sticky = sticky
                resp = self._rpc.list_workspace_sandboxes(req)
                sandboxes.extend(
                    Sandbox(
                        self,
                        sandbox_info(item),
                    )
                    for item in resp.sessions
                )
                page_token = advance_page_token(page_token, resp.next_page_token)
                if not page_token:
                    return sandboxes
        except Exception as err:
            raise map_rpc_error(err) from err

    def who_am_i(self) -> Identity:
        try:
            return identity(self._rpc.who_am_i(pb.WhoAmIRequest()))
        except Exception as err:
            raise map_rpc_error(err) from err

    def list_ci_runner_sizes(self) -> CIRunnerSizes:
        """List eligible Luxor CI sizes within the workspace's job limits.

        Each size includes a decimal USD price per minute, or an empty string
        when the workspace price is unavailable.
        """
        try:
            return ci_runner_sizes(self._rpc.list_ci_runner_sizes(pb.ListCIRunnerSizesRequest()))
        except Exception as err:
            raise map_rpc_error(err) from err

    def get_base_image_defaults(self, *, workspace_id: str = "") -> BaseImageDefaults:
        """The workspace's default base; an empty ``workspace_id`` uses the API key's workspace."""
        req = pb.GetBaseImageDefaultsRequest(workspace_id=workspace_id.strip())
        try:
            return base_image_defaults(self._rpc.get_base_image_defaults(req))
        except Exception as err:
            raise map_rpc_error(err) from err

    def get_usage(self) -> list[WorkspaceUsageLimit]:
        """Current usage against the workspace's limits.

        Concurrent compute is reported as ``max_concurrent_vcpus`` (a count) and
        ``max_concurrent_memory`` (bytes) when the workspace has those limits. Check
        them before creating a sandbox to show a "limit reached" state up front.
        ``max_concurrent_jobs`` is still returned for older clients.
        """
        req = pb.GetWorkspaceSandboxUsageRequest()
        try:
            resp = self._rpc.get_workspace_sandbox_usage(req)
            return [workspace_usage_limit(limit) for limit in resp.limits]
        except Exception as err:
            raise map_rpc_error(err) from err

    def ssh(self, session_id: str, *, gateway_url: str | None = None) -> "SSHConn":
        from .ssh import SSHConn, open_ssh_conn  # noqa: F401
        return open_ssh_conn(
            self._rpc,
            session_id,
            self.gateway_url,
            self.auth_token,
            override_gateway_url=gateway_url,
            gateway_address_explicit=self._gateway_explicit or bool(gateway_url),
        )

    def issue_ssh_cert(
        self,
        session_id: str,
        public_key: str,
        *,
        ttl: float | None = None,
    ) -> "SSHCert":
        from ._time import datetime_from_proto
        from .models import SSHCert

        req = build_issue_ssh_cert_request(session_id, public_key, ttl=ttl)
        try:
            resp = self._rpc.issue_ssh_cert(req)
            return SSHCert(
                ssh_cert=resp.ssh_cert,
                ca_pub=resp.ca_pub,
                pin_host_key=resp.pin_host_key,
                expires_at=datetime_from_proto(resp.expires_at) if resp.HasField("expires_at") else None,
                cert_serial=resp.cert_serial,
            )
        except Exception as err:
            raise map_rpc_error(err) from err


def _normalize_tags(tags: list[str]) -> list[str]:
    return [tag.strip().lower() for tag in tags if tag.strip()]


# How long a create waits for a container image to be prepared.
CONTAINER_IMAGE_BUILD_WAIT_TIMEOUT = 3600.0
# A prepared image can expire between the build finishing and the retried create.
_CONTAINER_IMAGE_CREATE_ATTEMPTS = 3


def _container_image(container_image: str | CreateContainerImage) -> CreateContainerImage:
    image = CreateContainerImage(container_image) if isinstance(container_image, str) else container_image
    if not image.ref.strip():
        raise ValueError("container_image ref is required")
    return image


def _container_image_wait_timeout(deadline: float | None) -> float:
    if deadline is None:
        return CONTAINER_IMAGE_BUILD_WAIT_TIMEOUT
    remaining = deadline - time.monotonic()
    if remaining <= 0:
        raise ContainerImageWaitTimeoutError("Image preparation timed out") from None
    return min(CONTAINER_IMAGE_BUILD_WAIT_TIMEOUT, remaining)


def _container_image_build_to_await(container_image: str | CreateContainerImage | None, attempt: int, err: Exception) -> str:
    """The image build a waiting create follows before retrying, or ""."""
    if not container_image or attempt >= _CONTAINER_IMAGE_CREATE_ATTEMPTS:
        return ""
    if isinstance(container_image, CreateContainerImage) and container_image.fail_if_not_ready:
        return ""
    mapped = map_rpc_error(err)
    return mapped.build_id if isinstance(mapped, ContainerImageNotReadyError) else ""


def _registry_ref(image: str | Image) -> str:
    """Resolve a launch ref; Image objects pin their immutable digest ref."""
    if isinstance(image, str):
        return image
    ref = image.digest_ref or image.ref
    if not ref:
        raise ValueError("image has no resolvable ref")
    return ref


def _template_id(template: str | Template) -> str:
    template_id = template if isinstance(template, str) else template.id
    template_id = template_id.strip()
    if not template_id:
        raise ValueError("from_template_spec requires a template ID or Template object")
    return template_id


def build_create_session_request(
    *,
    workspace_id: str | None = None,
    name: str | None = None,
    allow_inbound: bool = True,
    allow_outbound: bool = True,
    allow_domains: list[str] | None = None,
    allow_cidrs: list[str] | None = None,
    intercept_https: bool = False,
    allowed_ports: list[int] | None = None,
    public_egress: PublicEgressSpec | None = None,
    http_rules: list[EgressHttpRule] | None = None,
    egress_policies: list[str] | None = None,
    max_duration: float | int | object | None = None,
    idle_timeout_minutes: int | None = None,
    pause_retention: float | int | object | None = None,
    cpu_cores: int | None = None,
    memory_mb: int | None = None,
    disk_size_gb: int | None = None,
    metadata: dict[str, str] | None = None,
    tags: list[str] | None = None,
    env: dict[str, str] | None = None,
    ssh_authorized_keys: list[str] | None = None,
    snapshot_id: str | None = None,
    image: str | Image | None = None,
    container_image: str | CreateContainerImage | None = None,
    from_template_spec: str | Template | None = None,
    from_base_image: str | None = None,
    setup_env: dict[str, str] | None = None,
    setup_secrets: dict[str, str] | None = None,
    direct_runtime: TemplateSpec | None = None,
    secret_files: list[RuntimeSecretFile] | None = None,
    secret_policies: list[str] | None = None,
    secret_overrides: dict[str, str] | None = None,
    enable_opencode: bool = False,
    clone_repo_url: str | None = None,
    volumes: list[dict | tuple] | None = None,
    storage_mounts: list[StorageMountSpec | dict] | None = None,
    disable_storage_defaults: bool = False,
    excluded_default_mount_ids: list[str] | None = None,
    github_token: str | None = None,
    sticky: bool = False,
    wait_ready: bool = False,
    wait_for_runtime: bool = False,
    tailnet: TailnetAttachment | None = None,
    disable_tailnet: bool = False,
) -> "pb.CreateSessionRequest":
    """Build a CreateSessionRequest. Shared by the sync and async clients."""
    validate_create_resources(cpu_cores, memory_mb, disk_size_gb)

    req = pb.CreateSessionRequest(
        owner_type="SERVICE",
        owner_id="self",
        allow_inbound=allow_inbound,
        allow_outbound=allow_outbound,
        metadata=dict(metadata or {}),
        env=dict(env or {}),
        ssh_authorized_keys=list(ssh_authorized_keys or []),
        enable_opencode=enable_opencode,
        clone_repo_url=clone_repo_url or "",
        sticky=sticky,
        wait_ready=wait_ready,
        wait_for_runtime=wait_for_runtime,
        setup_env=dict(setup_env or {}),
        setup_secrets=dict(setup_secrets or {}),
        secret_overrides=dict(secret_overrides or {}),
        secret_files=list(secret_files or []),
        secret_policies=list(secret_policies or []),
        egress_policies=list(egress_policies or []),
    )
    if not valid_secret_files(req.secret_files, 0) or any(file.WhichOneof("format") == "source" for file in req.secret_files):
        raise ValueError("Invalid direct secret files; image source paths require a template build")
    if name:
        req.name = name
    if workspace_id and workspace_id.strip():
        req.workspace_id = workspace_id.strip()
    if tags:
        req.tags.extend(_normalize_tags(tags))
    inline_egress = inline_egress_policy_proto(
        allow_domains=allow_domains,
        allow_cidrs=allow_cidrs,
        intercept_https=intercept_https,
        allowed_ports=allowed_ports,
        public_egress=public_egress,
        http_rules=http_rules,
    )
    if inline_egress is not None:
        req.egress.CopyFrom(inline_egress)
    if max_duration is not None:
        req.max_duration.CopyFrom(duration(max_duration))
    if idle_timeout_minutes is not None:
        warnings.warn(
            "idle_timeout_minutes is deprecated and ignored; sandboxes do not "
            "auto-pause on idle. Use max_duration to bound a session's lifetime.",
            DeprecationWarning,
            stacklevel=3,
        )
    retention = duration(pause_retention)
    if retention is not None and (retention.seconds > 0 or retention.nanos > 0):
        req.pause_retention.CopyFrom(retention)
    if cpu_cores is not None:
        req.cpu_cores = cpu_cores
    if memory_mb is not None:
        req.memory_mb = memory_mb
    if disk_size_gb is not None:
        req.disk_size_gb = disk_size_gb
    if sum(1 for source in (snapshot_id, image, from_template_spec, container_image) if source) > 1:
        raise ValueError(
            "only one of image, container_image, snapshot_id, or from_template_spec may be set"
        )
    base = from_base_image.strip() if isinstance(from_base_image, str) else ""
    if from_base_image is not None and not well_formed_base(base):
        raise ValueError("Not a valid sandbox base version")
    if from_base_image is not None and (snapshot_id or image or from_template_spec or container_image):
        raise ValueError(
            "from_base_image cannot be combined with image, container_image, snapshot_id, or from_template_spec"
        )
    if snapshot_id:
        req.snapshot_id = snapshot_id
    if image:
        req.registry_ref = _registry_ref(image)
    if from_template_spec:
        req.template_spec_id = _template_id(from_template_spec)
    if container_image:
        image = _container_image(container_image)
        # The SDK waits on the build itself, so the create RPC never stays open for the whole build.
        req.container_image.CopyFrom(
            pb.CreateSessionContainerImage(
                ref=image.ref.strip(),
                credential_id=_resource_id(image.credential, "credential") if image.credential else "",
                fail_if_not_ready=True,
            )
        )
    if base:
        req.base_image_version = base
    if github_token:
        req.env["GH_TOKEN"] = github_token
        req.env["GIT_TOKEN"] = github_token
    for mount in volumes or []:
        if isinstance(mount, dict):
            req.volumes.append(
                pb.VolumeMount(
                    volume_id=mount["volume_id"],
                    mount_path=mount["mount_path"],
                    readonly=mount.get("read_only", False),
                )
            )
        else:
            volume_id, mount_path, *rest = mount
            req.volumes.append(
                pb.VolumeMount(volume_id=volume_id, mount_path=mount_path, readonly=bool(rest and rest[0]))
            )
    for mount in storage_mounts or []:
        req.storage_mounts.append(_storage.mount_spec(mount))
    req.disable_storage_defaults = disable_storage_defaults
    req.excluded_default_mount_ids.extend(mount_id.strip() for mount_id in excluded_default_mount_ids or [])
    if direct_runtime is not None:
        if from_template_spec:
            raise ValueError("direct_runtime conflicts with from_template_spec")
        req.runtime.CopyFrom(direct_runtime._to_direct_runtime_proto())
        if any(target in req.env for target in req.runtime.secret_env):
            raise ValueError("secret target conflicts with session environment")
        if any(target in req.env for target in req.runtime.variable_env):
            raise ValueError("variable target conflicts with session environment")
    if disable_tailnet and tailnet is not None:
        raise ValueError("choose a Tailscale connection or disable Tailscale")
    req.disable_tailnet = disable_tailnet
    if tailnet is not None:
        req.tailnet.CopyFrom(_tailnet_attachment_proto(tailnet))
    return req


def _tailnet_attachment_proto(attachment: TailnetAttachment):
    if attachment.provider != "tailscale":
        raise ValueError("unsupported tailnet provider")
    if attachment.profile_id:
        if attachment.auth_key is not None:
            raise ValueError("provide one tailnet credential: auth_key or profile_id")
        credential = {"profile_id": attachment.profile_id}
    else:
        if not isinstance(attachment.auth_key, TailnetAuthKey):
            raise TypeError("tailnet auth_key must be a TailnetAuthKey")
        credential = {"auth_key": attachment.auth_key._wire_value()}
    exit_policies = {
        None: pb.TAILNET_EXIT_POLICY_UNSPECIFIED,
        "luxor_allowlist": pb.TAILNET_EXIT_POLICY_LUXOR_ALLOWLIST,
        "tenki_allowlist": pb.TAILNET_EXIT_POLICY_LUXOR_ALLOWLIST,
        "exit_node_managed": pb.TAILNET_EXIT_POLICY_EXIT_NODE_MANAGED,
    }
    pause_policies = {
        None: pb.TAILNET_EPHEMERAL_PAUSE_POLICY_UNSPECIFIED,
        "reject": pb.TAILNET_EPHEMERAL_PAUSE_POLICY_REJECT,
        "recreate_on_resume": pb.TAILNET_EPHEMERAL_PAUSE_POLICY_RECREATE_ON_RESUME,
    }
    try:
        exit_policy = exit_policies[attachment.exit_policy]
    except KeyError as err:
        raise ValueError(f"unsupported tailnet exit policy {attachment.exit_policy!r}") from err
    try:
        pause_policy = pause_policies[attachment.ephemeral_pause_policy]
    except KeyError as err:
        raise ValueError(
            f"unsupported tailnet ephemeral pause policy {attachment.ephemeral_pause_policy!r}"
        ) from err
    return pb.TailnetAttachment(
        provider=attachment.provider,
        hostname=attachment.hostname,
        tags=attachment.tags,
        ephemeral=attachment.ephemeral,
        control_url=attachment.control_url,
        exit_node=attachment.exit_node,
        accept_routes=attachment.accept_routes,
        accept_dns=attachment.accept_dns,
        wake_on_connect=attachment.wake_on_connect,
        expose_ports=attachment.expose_ports,
        exposed_ports=[pb.TailnetPort(port=endpoint.port, protocol={"tcp": pb.TAILNET_PORT_PROTOCOL_TCP, "udp": pb.TAILNET_PORT_PROTOCOL_UDP}[endpoint.protocol]) for endpoint in attachment.exposed_ports],
        wait_for_online=attachment.wait_for_online,
        **credential,
        profile_revision=attachment.profile_revision,
        exit_policy=exit_policy,
        ephemeral_pause_policy=pause_policy,
    )


def _create_wait_timeout(timeout: float | None, from_template_spec: str | Template | None) -> float:
    if timeout is not None:
        return timeout
    return 7200 if from_template_spec else 180


def build_issue_ssh_cert_request(session_id: str, public_key: str, *, ttl: float | None = None):
    """Build an IssueSandboxSSHCertRequest. Shared by the sync and async clients."""
    import datetime as _dt

    from ._pb import ssh_pb

    req = ssh_pb.IssueSandboxSSHCertRequest(
        session_id=session_id.strip(),
        public_key=public_key.strip(),
    )
    if ttl is not None:
        from google.protobuf.duration_pb2 import Duration

        d = Duration()
        d.FromTimedelta(_dt.timedelta(seconds=ttl))
        req.requested_ttl.CopyFrom(d)
    return req
