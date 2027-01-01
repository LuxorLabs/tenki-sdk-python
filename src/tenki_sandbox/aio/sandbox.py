from __future__ import annotations

from ..github_token import github_injection_credentials

from ..injection_credentials import InjectionCredentialInput, InjectionCredentialMetadata, credentials_pb, injection_input, injection_metadata, injection_revision, safe_injection_error

import asyncio
import contextlib
import dataclasses
import threading
import time
from datetime import datetime, timedelta, timezone
from typing import Sequence

from .. import _storage, constants
from .._convert import exposed_port, sandbox_info
from .._pb import pb
from ..constants import DEFAULT_UPLOAD_IDLE_TIMEOUT, DEFAULT_UPLOAD_RETRIES
from .._time import duration, seconds
from ..client import _normalize_tags
from ..data_plane import _credential_error_state, _session_may_still_start
from ..errors import (
    FILE_USER_UNSUPPORTED,
    RUN_AS_USER_UNSUPPORTED,
    CapabilityUnavailableError,
    CommandTimeoutError,
    InvalidStateError,
    PauseFailedError,
    PauseWaitCancelledError,
    ResumeWaitCancelledError,
    ResumeWaitTimeoutError,
    VolumeDetachWaitTimeoutError,
    SessionNotFoundError,
    UnavailableError,
    WaitReadyFailedError,
    _DataPlaneUnavailableError,
    _SessionTerminalStateError,
    map_fork_error,
    map_rpc_error,
)
from ..models import (
    PublicEgressSpec,
    CommandResult,
    EgressHttpRule,
    ExposedPort,
    CreateContainerImage,
    Image,
    SandboxInfo,
    SecretsRefresh,
    SecretVersion,
    SessionEgressPolicy,
    SessionCost,
    SessionMetrics,
    TailnetAttachment,
    TailnetStatus,
    Template,
    VolumeMount,
    StorageMount,
    StorageMountSpec,
)
from ..sandbox import (
    _RESUME_RETRY_BUDGET,
    _RESUME_RETRY_INITIAL_DELAY,
    _RESUME_RETRY_MAX_DELAY,
    _WaitStreamEndedError,
    _is_retryable_wait_poll_error,
    _is_retryable_wait_stream_error,
    _raise_mapped,
    _resume_failed_error,
    _validate_max_output_bytes,
    _wait_poll_call_kwargs,
    _wait_ready_timeout,
)
from ..secret_files import RuntimeSecretFile
from ..template_spec import TemplateSpec
from ..warning import (
    SandboxWarning,
    WarningHandler,
    default_warning_handler,
    emit_warnings,
    sandbox_warnings_from_proto,
)
from .data_plane import (
    AsyncDataPlaneCredentialManager,
    AsyncGrpcDataPlaneRPC,
    _AsyncDataPlaneEndpointHints,
)
from .fs import AsyncSandboxFS
from .git import AsyncSandboxGit
from ..process import _DATA_PLANE_READY_TIMEOUT
from .process import AsyncProcess


class AsyncSandbox:
    def __init__(
        self,
        client,
        info: SandboxInfo,
        *,
        warnings: tuple[SandboxWarning, ...] = (),
        owns_client: bool = False,
        data_plane_endpoint: str = "",
        data_plane_credential=None,
        data_plane_route_status=None,
    ) -> None:
        self._client = client
        self._info = info
        self.warnings = warnings
        self._owns_client = owns_client
        self._detached = False
        self._data_plane_endpoint_hints = _AsyncDataPlaneEndpointHints()
        self._data_plane_lock = asyncio.Lock()
        self._operation_credential: asyncio.Task | None = None
        self._operation_waiters = 0
        self._data_plane_credentials: AsyncDataPlaneCredentialManager | None = None
        # The current credential's word that the sandbox's host honours a named exec user.
        self._run_as_user_supported = False
        self._file_user_supported = False
        self._data_plane_rpc: AsyncGrpcDataPlaneRPC | None = None
        self._data_plane_verified = False
        self._data_plane_from_hint = False
        # Set by close(); keeps a late response from re-arming a closed sandbox.
        self._data_plane_closed = False
        self._data_plane_generation = 0
        self._credential_lookup = 0
        self._applied_lookup = 0
        # Serializes close() so concurrent callers issue one TerminateSession.
        self._close_lock = asyncio.Lock()
        self._close_done = False
        self._released = False
        # A FAILED route carries a stale/dead endpoint; leave _data_plane_rpc
        # unset so first use re-bootstraps via CreateSessionCredential (mirrors
        # the sync client). Binding it would route every fs/exec/dial to a dead
        # endpoint with no recovery.
        self._bind_data_plane(
            data_plane_endpoint, data_plane_credential, data_plane_route_status
        )
        self.fs = AsyncSandboxFS(self._file_rpc, info.id, require_file_user=self._file_rpc, sandbox=self)
        self.git = AsyncSandboxGit(self)

    def _bind_data_plane(
        self,
        endpoint: str = "",
        credential=None,
        route_status=None,
        *,
        from_hint: bool = False,
    ) -> None:
        # Synchronous bind for construction: no existing rpc to close and no loop
        # yet. `_apply_data_plane_response` is the async equivalent used later.
        if route_status == pb.DATA_PLANE_ROUTE_STATUS_FAILED:
            return
        endpoint = (endpoint or "").strip()
        if credential is not None and self._data_plane_credentials is None:
            self._data_plane_credentials = AsyncDataPlaneCredentialManager(
                self, credential, endpoint
            )
        if not endpoint:
            hint = self._data_plane_endpoint_hints.current()
            if hint and self._data_plane_credentials is not None:
                endpoint = hint
                from_hint = True
            else:
                return
        if not from_hint:
            self._data_plane_endpoint_hints.remember(endpoint)
        if credential is not None or self._data_plane_credentials is None:
            self._data_plane_credentials = AsyncDataPlaneCredentialManager(
                self, credential, endpoint
            )
        self._data_plane_credentials.adopt_endpoint(endpoint)
        self._data_plane_rpc = AsyncGrpcDataPlaneRPC(
            endpoint, self._data_plane_credentials, self.id
        )
        self._data_plane_from_hint = from_hint
        self._data_plane_verified = route_status == pb.DATA_PLANE_ROUTE_STATUS_VERIFIED

    async def _apply_data_plane_response(
        self,
        endpoint: str = "",
        credential=None,
        route_status=None,
        *,
        from_hint: bool = False,
        generation: int | None = None,
        lookup: int = 0,
    ) -> None:
        # Re-apply an endpoint/route observed while waiting (WaitSession frames).
        # Skips FAILED and may replace an existing rpc, so it awaits close().
        if route_status == pb.DATA_PLANE_ROUTE_STATUS_FAILED:
            return
        endpoint = (endpoint or "").strip()
        async with self._data_plane_lock:
            if self._data_plane_closed:
                return
            if generation is not None and generation != self._data_plane_generation:
                return
            if lookup:
                if lookup < self._applied_lookup:
                    return
                # Only a usable answer supersedes older lookups, as in the Go SDK.
                if credential is not None and not (
                    route_status == pb.DATA_PLANE_ROUTE_STATUS_NOT_READY and not endpoint
                ):
                    self._applied_lookup = lookup
            if credential is not None:
                self._run_as_user_supported = bool(credential.run_as_user_supported)
                self._file_user_supported = bool(credential.file_user_supported)
            if credential is not None and self._data_plane_credentials is None:
                self._data_plane_credentials = AsyncDataPlaneCredentialManager(
                    self, credential, endpoint
                )
            if not endpoint:
                hint = self._data_plane_endpoint_hints.current()
                if hint and self._data_plane_credentials is not None:
                    endpoint = hint
                    from_hint = True
                else:
                    return
            if not from_hint:
                self._data_plane_endpoint_hints.remember(endpoint)
            if (
                self._data_plane_rpc is not None
                and getattr(self._data_plane_rpc, "endpoint", "") == endpoint
            ):
                if credential is not None and self._data_plane_credentials is not None:
                    self._data_plane_credentials.set(credential, endpoint)
                self._data_plane_from_hint = from_hint
                if route_status == pb.DATA_PLANE_ROUTE_STATUS_VERIFIED:
                    self._data_plane_verified = True
                return
            if self._data_plane_rpc is not None:
                await self._data_plane_rpc.close()
                if self._data_plane_closed:
                    return
            if credential is not None and self._data_plane_credentials is not None:
                self._data_plane_credentials.stop()
            if credential is not None or self._data_plane_credentials is None:
                self._data_plane_credentials = AsyncDataPlaneCredentialManager(
                    self, credential, endpoint
                )
            self._data_plane_credentials.adopt_endpoint(endpoint)
            self._data_plane_rpc = AsyncGrpcDataPlaneRPC(
                endpoint, self._data_plane_credentials, self.id
            )
            self._data_plane_from_hint = from_hint
            self._data_plane_verified = (
                route_status == pb.DATA_PLANE_ROUTE_STATUS_VERIFIED
            )

    async def _file_rpc(self, user: str | None = None):
        return await self._operation_data_plane(file=True, user=user)

    async def _session_rpc(self):
        return (await self._ensure_data_plane()) or self._client._rpc

    async def _verify_serving(self) -> None:
        # An eagerly-bound but unverified endpoint may not be routable yet; probe
        # once (retries edge-not-ready) before first use, like the sync client.
        async with self._data_plane_lock:
            if self._data_plane_verified or self._data_plane_rpc is None:
                return
            ensure_serving = getattr(self._data_plane_rpc, "ensure_serving", None)
            if ensure_serving is not None:
                rpc = self._data_plane_rpc
                try:
                    await ensure_serving(self.id)
                except Exception as err:
                    if self._data_plane_credentials is not None:
                        self._data_plane_credentials.stop()
                        self._data_plane_credentials = None
                    await rpc.close()
                    self._data_plane_rpc = None
                    self._data_plane_verified = False
                    self._data_plane_from_hint = False
                    raise map_rpc_error(err) from err
            self._data_plane_verified = True

    async def _operation_data_plane(self, *, file: bool, user: str | None = None):
        # A named follower keeps waiting until a placement check has run; a plain bootstrap it joined is not one.
        followup = False
        while True:
            if self._data_plane_closed:
                raise RuntimeError("sandbox session handle closed or released")
            refresh = bool(user) and not (self._file_user_supported if file else self._run_as_user_supported)
            if followup and not refresh:
                break
            pending = self._operation_credential
            owner = pending is None
            if owner:
                if not refresh and self._data_plane_rpc is not None and not self._credential_stale():
                    break
                pending = asyncio.create_task(self._bootstrap_operation(refresh))
                self._operation_credential = pending
            self._operation_waiters += 1
            try:
                refreshed = await asyncio.shield(pending)
            finally:
                if self._operation_credential is pending:
                    self._operation_waiters -= 1
                    if pending.done() or not self._operation_waiters:
                        self._operation_credential = None
                        self._operation_waiters = 0
                        if not pending.done():
                            pending.cancel()
            if owner or refreshed or not user:
                break
            followup = True
        if self._data_plane_closed:
            raise RuntimeError("sandbox session handle closed or released")
        rpc = None
        if self._data_plane_rpc is not None:
            rpc = await self._ensure_data_plane(verify_serving=file)
        if rpc is None:
            raise _DataPlaneUnavailableError("sandbox data-plane endpoint unavailable")
        if user:
            if file and not self._file_user_supported:
                raise CapabilityUnavailableError(FILE_USER_UNSUPPORTED, primitive="file")
            if not file and not self._run_as_user_supported:
                raise CapabilityUnavailableError(RUN_AS_USER_UNSUPPORTED, primitive="run")
        return rpc

    async def _bootstrap_operation(self, refresh: bool) -> bool:
        """Return whether this lookup counts as a named caller's check of the placed host."""
        try:
            if not refresh and self._data_plane_rpc is not None:
                await self._ensure_data_plane(verify_serving=False)
                if self._data_plane_rpc is not None:
                    return False
            await self._renew_placed_credential()
            return refresh
        except InvalidStateError as err:
            if not self._client._auto_resume or _credential_error_state(err) != "PAUSED":
                raise
        await self._resume(async_=False, automatic=True)
        await self._renew_placed_credential()
        return True

    async def _ensure_data_plane(self, *, verify_serving: bool = True):
        # CreateSessionResponse returns the endpoint empty pre-provision; bootstrap
        # via CreateSessionCredential on first data-plane use (mirrors the Go SDK).
        if self._data_plane_closed:
            raise RuntimeError("sandbox session handle closed or released")
        if self._data_plane_rpc is not None:
            if self._credential_stale():
                # The session moved to another host, or background renewal could not run before the credential expired.
                await self._renew_data_plane()
                if self._credential_bound_elsewhere():
                    return None
            if verify_serving:
                await self._verify_serving()
            if self._data_plane_credentials is not None:
                # Recover renewal if the manager was constructed without a loop.
                self._data_plane_credentials.ensure_scheduled()
            return self._data_plane_rpc
        if (
            self._data_plane_credentials is not None
            and self._data_plane_credentials.current()
        ):
            endpoint = await self._data_plane_endpoint_hints.resolve(
                self._renew_data_plane
            )
        else:
            endpoint = await self._renew_data_plane()
        if not endpoint:
            return None
        if self._data_plane_rpc is None:
            await self._apply_data_plane_response(endpoint, from_hint=True)
        if verify_serving:
            await self._verify_serving()
        if self._data_plane_credentials is not None:
            self._data_plane_credentials.ensure_scheduled()
        return self._data_plane_rpc

    def _credential_stale(self) -> bool:
        return self._credential_bound_elsewhere() or (
            self._data_plane_credentials is not None and self._data_plane_credentials.expired()
        )

    def _credential_bound_elsewhere(self) -> bool:
        if self._data_plane_rpc is None or self._data_plane_credentials is None:
            return False
        _, bound = self._data_plane_credentials.current_for(
            getattr(self._data_plane_rpc, "endpoint", "")
        )
        return not bound

    async def _renew_placed_credential(self) -> None:
        """Wait for a placed host, including while the session is not running yet."""
        deadline = time.monotonic() + _DATA_PLANE_READY_TIMEOUT
        attempt = 0
        while True:
            if self._data_plane_closed:
                raise RuntimeError("sandbox session handle closed or released")
            generation = self._data_plane_generation
            try:
                resp = await self._renew_data_plane_response()
            except Exception as err:
                remaining = deadline - time.monotonic()
                if remaining <= 0 or not _session_may_still_start(err):
                    raise
            else:
                if self._data_plane_closed:
                    raise RuntimeError("sandbox session handle closed or released")
                if generation != self._data_plane_generation:
                    if time.monotonic() >= deadline:
                        raise _DataPlaneUnavailableError("sandbox data-plane endpoint unavailable after waiting for placement")
                    continue
                status = resp.route_status if resp is not None else pb.DATA_PLANE_ROUTE_STATUS_UNSPECIFIED
                if status == pb.DATA_PLANE_ROUTE_STATUS_FAILED:
                    raise _DataPlaneUnavailableError(
                        "sandbox data-plane endpoint unavailable "
                        f"(route status {pb.DataPlaneRouteStatus.Name(status)})"
                    )
                # The engine's own answer, not a remembered endpoint hint: NOT_READY with none means still placing.
                placing = (
                    status == pb.DATA_PLANE_ROUTE_STATUS_NOT_READY
                    and not resp.data_plane_endpoint.strip()
                )
                if not placing:
                    return
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    raise _DataPlaneUnavailableError(
                        "sandbox data-plane endpoint unavailable "
                        f"(route status {pb.DataPlaneRouteStatus.Name(status)} after waiting for placement)"
                    )
            attempt += 1
            await asyncio.sleep(min(0.05 * attempt, 0.75, max(remaining, 0)))

    async def _renew_data_plane_response(self):
        """Return the applied response, or None for an obsolete lookup or missing credential RPC."""
        async with self._data_plane_lock:
            generation = self._data_plane_generation
            self._credential_lookup += 1
            lookup = self._credential_lookup
        try:
            resp = await self._client._rpc.create_session_credential(
                pb.CreateSessionCredentialRequest(session_id=self.id)
            )
        except AttributeError:
            return None
        except Exception as err:
            mapped = map_rpc_error(err)
            if isinstance(mapped, InvalidStateError) and _credential_error_state(mapped) == "PAUSED":
                if not await self._reset_data_plane(generation=generation, lookup=lookup):
                    return None
            if mapped is err:
                raise
            raise mapped from err
        await self._apply_data_plane_response(
            resp.data_plane_endpoint.strip(),
            resp.credential if resp.HasField("credential") else None,
            resp.route_status,
            generation=generation,
            lookup=lookup,
        )
        if generation != self._data_plane_generation or lookup < self._applied_lookup:
            return None
        return resp

    async def _renew_data_plane(self) -> str:
        resp = await self._renew_data_plane_response()
        if resp is None:
            return ""
        endpoint = resp.data_plane_endpoint.strip()
        if resp.route_status == pb.DATA_PLANE_ROUTE_STATUS_FAILED:
            return ""
        if endpoint:
            return endpoint
        if self._data_plane_rpc is not None:
            return self._data_plane_endpoint_hints.current()
        return ""

    def _data_plane_provisioning_pending(self, rpc) -> bool:
        return self._data_plane_rpc is rpc and not self._data_plane_verified

    def _mark_data_plane_serving(self, rpc) -> None:
        if self._data_plane_rpc is rpc:
            self._data_plane_verified = True

    async def _refresh_hinted_data_plane(self, rpc) -> None:
        if self._data_plane_rpc is not rpc or not self._data_plane_from_hint:
            return
        await self._renew_data_plane()

    async def _reset_data_plane(
        self, *, generation: int | None = None, lookup: int = 0,
        info: SandboxInfo | None = None, automatic: bool = False,
    ) -> bool:
        async with self._data_plane_lock:
            if generation is not None and generation != self._data_plane_generation:
                return False
            if lookup and lookup < self._applied_lookup:
                return False
            if automatic and self._data_plane_closed:
                raise RuntimeError("sandbox session handle closed or released")
            if info is not None:
                self._info = info
            self._data_plane_generation += 1
            if self._data_plane_credentials is not None:
                self._data_plane_credentials.stop()
                self._data_plane_credentials = None
            rpc, self._data_plane_rpc = self._data_plane_rpc, None
            self._run_as_user_supported = False
            self._file_user_supported = False
            self._data_plane_endpoint_hints.clear()
            self._data_plane_verified = False
            self._data_plane_from_hint = False
            if rpc is not None:
                await rpc.close()
            return True

    async def _apply_update(self, info: SandboxInfo, generation: int) -> None:
        if info.state != "PAUSED":
            self._info = info
        elif not await self._reset_data_plane(generation=generation, info=info):
            # The response crossed a reset, so it may predate a resume. The write landed, so a failed read must not make the caller repeat it.
            with contextlib.suppress(Exception):
                await self.refresh()

    @classmethod
    async def create(
        cls,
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
        workspace_id: str | None = None,
        name: str | None = None,
        wait: bool = True,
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
        direct_runtime: TemplateSpec | None = None,
        secret_files: list[RuntimeSecretFile] | None = None,
        secret_policies: list[str] | None = None,
        secret_overrides: dict[str, str] | None = None,
        setup_env: dict[str, str] | None = None,
        setup_secrets: dict[str, str] | None = None,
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
    ) -> "AsyncSandbox":
        """Create a sandbox on a client this sandbox owns and closes.

        Accepts every ``AsyncClient`` connection argument and every
        ``AsyncClient.create`` argument; see ``Client.create`` for resource
        bounds and egress rules. ``timeout`` is the client transport timeout,
        not the readiness budget; construct a client and call
        ``AsyncClient.create(timeout=...)`` to set that.
        """
        from .client import AsyncClient

        # timeout is the transport timeout here; Client.create's is the wait budget.
        client = AsyncClient(
            auth_token=auth_token,
            api_key=api_key,
            base_url=base_url,
            gateway_url=gateway_url,
            timeout=timeout,
            upload_idle_timeout=upload_idle_timeout,
            upload_retries=upload_retries,
            warning_handler=warning_handler,
            auto_resume=auto_resume,
        )
        try:
            return await client.create(
                workspace_id=workspace_id,
                name=name,
                wait=wait,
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
                direct_runtime=direct_runtime,
                secret_overrides=secret_overrides,
                secret_files=secret_files,
                secret_policies=secret_policies,
                setup_env=setup_env,
                setup_secrets=setup_secrets,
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
                _owns_client=True,
            )
        except WaitReadyFailedError:
            # The sandbox rides out on the error and owns this client; closing it
            # here would strip the caller of the handle they terminate it with.
            raise
        except BaseException:
            await client.close()
            raise

    def __repr__(self) -> str:
        return f"AsyncSandbox(id={self.id!r}, name={self.name!r}, state={self.state!r})"

    @property
    def id(self) -> str:
        return self._info.id

    @property
    def info(self) -> SandboxInfo:
        return self._info

    @property
    def state(self) -> str:
        return self._info.state

    @property
    def name(self) -> str:
        return self._info.name

    @property
    def guest_control_denied(self) -> bool:
        return self._info.guest_control_denied

    @property
    def zero_data_retention(self) -> bool:
        return self._info.zero_data_retention

    @property
    def base_image_id(self) -> str:
        """Base image the rootfs descends from, such as ``sandbox`` or ``sandbox-v2``."""
        return self._info.base_image_id

    @property
    def has_runtime_secrets(self) -> bool:
        return self._info.has_runtime_secrets

    @property
    def egress(self) -> SessionEgressPolicy:
        return self._info.egress

    @property
    def tailnet_status(self) -> TailnetStatus | None:
        return self._info.tailnet_status

    @property
    def network_mode(self) -> str:
        return self._info.network_mode

    @property
    def network_restriction_reason(self) -> str:
        return self._info.network_restriction_reason

    async def __aenter__(self) -> "AsyncSandbox":
        return self

    async def __aexit__(self, exc_type, exc, tb) -> None:
        if not self._detached:
            await self.close()
        if self._owns_client:
            await self._client.close()

    def detach(self) -> None:
        self._detached = True

    async def refresh(self) -> SandboxInfo:
        generation = self._data_plane_generation
        info = (await self._client.get(self.id)).info
        # A PAUSED read that crossed a reset may predate a resume, so confirm it before retiring the live host.
        if info.state == "PAUSED" and generation != self._data_plane_generation:
            info = (await self._client.get(self.id)).info
        if info.state == "PAUSED":
            await self._reset_data_plane(info=info)
        else:
            self._info = info
        return self._info

    async def metrics(
        self, *, window: float | int | object | None = None
    ) -> SessionMetrics:
        return await self._client.get_session_metrics(self.id, window=window)

    async def cost(self) -> SessionCost:
        return await self._client.get_session_cost(self.id)

    async def wait_ready(self, timeout: float = 180) -> None:
        deadline = time.monotonic() + timeout
        try:
            await self._wait_ready_stream(timeout)
            return
        except Exception as err:
            if not _is_retryable_wait_stream_error(err) or time.monotonic() >= deadline:
                if hasattr(err, "code"):
                    raise map_rpc_error(err) from err
                raise
        await self._wait_ready_poll(max(0, deadline - time.monotonic()))

    async def _wait_ready_stream(self, timeout: float) -> None:
        generation = self._data_plane_generation
        async for resp in self._client._rpc.wait_session(
            pb.WaitSessionRequest(session_id=self.id), timeout=timeout
        ):
            info = sandbox_info(resp.session)
            if info.state == "PAUSED":
                await self._reset_data_plane(generation=generation, info=info)
                raise _WaitStreamEndedError("sandbox paused while waiting for readiness")
            await self._apply_data_plane_response(
                resp.data_plane_endpoint,
                resp.credential if resp.HasField("credential") else None,
                resp.route_status,
                generation=generation,
            )
            async with self._data_plane_lock:
                if generation != self._data_plane_generation:
                    raise _WaitStreamEndedError("sandbox changed host while waiting for readiness")
                self._info = info
            if self.state == "RUNNING":
                return
            if self.state in {"TERMINATING", "TERMINATED"}:
                raise _SessionTerminalStateError(f"sandbox entered terminal state: {self.state}")
        if self.state == "RUNNING":
            return
        if self.state in {"TERMINATING", "TERMINATED"}:
            raise _SessionTerminalStateError(f"sandbox entered terminal state: {self.state}")
        raise _WaitStreamEndedError(f"readiness stream ended before sandbox {self.id} became ready")

    async def _wait_ready_poll(self, timeout: float) -> None:
        deadline = time.monotonic() + timeout
        last_err: Exception | None = None
        while True:
            try:
                resp = await self._client._rpc.get_session(
                    pb.GetSessionRequest(session_id=self.id),
                    **_wait_poll_call_kwargs(self._client._rpc, deadline),
                )
                self._info = sandbox_info(resp.session)
            except Exception as err:
                if not _is_retryable_wait_poll_error(err):
                    _raise_mapped(err)
                last_err = err
            else:
                if self.state == "RUNNING":
                    return
                if self.state in {"TERMINATING", "TERMINATED"}:
                    raise _SessionTerminalStateError(f"sandbox entered terminal state: {self.state}")
            if time.monotonic() >= deadline:
                break
            await asyncio.sleep(min(0.5, max(0.0, deadline - time.monotonic())))
        raise _wait_ready_timeout(self.id, last_err)

    async def wait_paused(
        self,
        timeout: float = 180,
        *,
        cancel_event: asyncio.Event | threading.Event | None = None,
    ) -> None:
        """Wait locally for a durable pause without cancelling the remote pause."""
        deadline = time.monotonic() + timeout if timeout > 0 else None
        started = time.monotonic()
        saw_pausing = False
        while True:
            if cancel_event is not None and cancel_event.is_set():
                raise PauseWaitCancelledError(
                    f"wait for sandbox {self.id} to pause cancelled locally"
                )
            try:
                await self.refresh()
            except (SessionNotFoundError, UnavailableError):
                pass
            else:
                if self.state == "PAUSED":
                    return
                if self.state in {"TERMINATING", "TERMINATED"}:
                    raise _SessionTerminalStateError(f"sandbox entered terminal state: {self.state}")
                if self.state == "PAUSING":
                    saw_pausing = True
                elif self.state == "RUNNING" and (
                    saw_pausing or time.monotonic() - started > 3
                ):
                    raise PauseFailedError(
                        f"pause failed: sandbox {self.id} reverted to {self.state}"
                    )
            delay = constants.snapshot_ready_poll_delay(time.monotonic() - started)
            if deadline is not None:
                # The last sleep ends at the deadline, so a pause that lands just before it is still seen.
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    break
                delay = min(delay, remaining)
            await asyncio.sleep(delay)
        raise TimeoutError(f"timeout waiting for sandbox {self.id} to pause")

    async def wait_resumed(
        self,
        timeout: float = 180,
        *,
        cancel_event: asyncio.Event | threading.Event | None = None,
    ) -> None:
        """Wait locally for an in-flight resume without cancelling the remote resume."""
        deadline = time.monotonic() + timeout
        started = time.monotonic()
        saw_resuming = False
        paused_at = self._info.paused_at
        while time.monotonic() < deadline:
            if cancel_event is not None and cancel_event.is_set():
                raise ResumeWaitCancelledError(
                    f"wait for sandbox {self.id} to resume cancelled locally"
                )
            try:
                await self.refresh()
            except (SessionNotFoundError, UnavailableError):
                pass
            else:
                if self.state == "RUNNING":
                    return
                if self.state in {"TERMINATING", "TERMINATED"}:
                    raise _SessionTerminalStateError(f"sandbox entered terminal state: {self.state}")
                if self.state == "RESUMING":
                    saw_resuming = True
                    paused_at = self._info.paused_at or paused_at
                elif self.state == "PAUSING" and (
                    saw_resuming or time.monotonic() - started > 3
                ):
                    # PAUSING only follows RUNNING, so a fresh read means the resume
                    # landed before a concurrent pause.
                    return
                elif self.state in {"PAUSED", "USER_SHUTDOWN"} and (
                    saw_resuming or time.monotonic() - started > 3
                ):
                    # A landed resume clears paused_at, and a later pause or shutdown
                    # sets a newer one; a revert or snapshot migration keeps it.
                    if (
                        paused_at is not None
                        and not self._info.last_resume_error
                        and self._info.paused_at != paused_at
                    ):
                        return
                    raise _resume_failed_error(self.id, self._info)
            await asyncio.sleep(0.5)
        raise ResumeWaitTimeoutError(
            f"timeout waiting for sandbox {self.id} to resume; it may still be resuming, "
            "call wait_resumed to keep waiting"
        )

    async def start(
        self,
        *argv: str | Sequence[str],
        cwd: str | None = None,
        env: dict[str, str] | None = None,
        timeout: float | int | object | None = None,
        stdin: bytes | str | None = None,
        privileged: bool = False,
        user: str | None = None,
        stream_only: bool = False,
        max_output_bytes: int | None = None,
        with_secrets: bool = False,
    ) -> AsyncProcess:
        return await AsyncProcess.start(
            self,
            self.id,
            argv,
            cwd=cwd,
            env=env,
            timeout=timeout,
            stdin=stdin,
            privileged=privileged,
            user=user,
            stream_only=stream_only,
            max_output_bytes=max_output_bytes,
            with_secrets=with_secrets,
        )

    async def exec(
        self,
        *argv: str | Sequence[str],
        cwd: str | None = None,
        env: dict[str, str] | None = None,
        timeout: float | int | object | None = None,
        input: bytes | str | None = None,
        check: bool = False,
        privileged: bool = False,
        user: str | None = None,
        max_output_bytes: int | None = None,
        with_secrets: bool = False,
    ) -> CommandResult:
        """Runs argv to completion; ``with_secrets`` adds the secrets delivered to the session, and ``env`` still wins.

        ``max_output_bytes`` caps the output retained per stream (None or 0 is unlimited).

        ``user`` names the guest account to run as, such as ``"root"``, with its groups, ``HOME``,
        ``USER`` and ``LOGNAME``; omitted runs as the session user. ``privileged`` runs as root but
        keeps the session user's environment; prefer ``user="root"``. With ``privileged``, ``user``
        must be ``"root"``.
        """
        _validate_max_output_bytes(max_output_bytes)
        proc = await self.start(
            *argv,
            cwd=cwd,
            env=env,
            timeout=timeout,
            stdin=input,
            privileged=privileged,
            user=user,
            max_output_bytes=max_output_bytes,
            with_secrets=with_secrets,
        )
        # Drop the live streams nobody reads, so memory stays within the retained cap.
        await proc.stdout.cancel()
        await proc.stderr.cancel()
        if input is None:
            await proc.close_stdin()
        result = await proc.wait()
        if check:
            result.check()
        return result

    async def shell(self, command: str, **kwargs) -> CommandResult:
        """Run ``command`` through a login shell.

        A login shell sources the guest's startup files, so a ``cd`` in
        ``~/.bashrc`` or ``~/.profile`` runs before ``command`` and wins over
        ``cwd``. Call ``exec("bash", "-c", command)`` when the directory must hold.
        """
        return await self.exec("bash", "-lc", command, **kwargs)

    async def release(self) -> None:
        # Permanently free the local data plane without terminating the sandbox.
        async with self._close_lock:
            self._released = True
            self._detached = True
            self._data_plane_closed = True
            await self._reset_data_plane()

    async def close(self) -> None:
        """Terminate this sandbox.

        Idempotent and safe to call concurrently: the first successful call
        terminates and every later one is a no-op. A failed call stays
        retryable.
        """
        async with self._close_lock:
            if self._close_done:
                return
            # Latch the data plane shut before terminating, so a renewal in
            # flight cannot revive the renewal task or the channel. Tear down
            # under the lock and null the fields (like resume()), so a closed
            # channel is never left referenced for a later data-plane call.
            self._data_plane_closed = True
            await self._reset_data_plane()
            try:
                resp = await self._client._rpc.terminate_session(
                    pb.TerminateSessionRequest(session_id=self.id)
                )
            except Exception as err:
                self._data_plane_closed = self._released
                raise map_rpc_error(err) from err
            self._close_done = True
            if resp.session:
                self._info = sandbox_info(resp.session)

    terminate = close

    async def close_if_open(self) -> None:
        if self.state not in {"TERMINATING", "TERMINATED"}:
            await self.close()

    async def update(
        self,
        *,
        name: str | None = None,
        tags: list[str] | None = None,
        sticky: bool | None = None,
        max_duration: float | int | object | None = None,
    ) -> None:
        req = pb.UpdateSessionRequest(session_id=self.id)
        if name is not None:
            req.name = name
        if tags is not None:
            normalized = _normalize_tags(tags)
            if normalized:
                req.tags.extend(normalized)
            else:
                req.clear_tags = True
        if sticky is not None:
            req.sticky = sticky
        if max_duration is not None:
            max_duration_proto = duration(max_duration)
            if (
                max_duration_proto.seconds + max_duration_proto.nanos / 1_000_000_000
                <= 0
            ):
                raise ValueError("max_duration must be greater than zero")
            if sticky is None:
                raise ValueError("sticky must be set when max_duration is provided")
            req.max_duration.CopyFrom(max_duration_proto)
        generation = self._data_plane_generation
        try:
            resp = await self._client._rpc.update_session(req)
            if resp.session:
                await self._apply_update(sandbox_info(resp.session), generation)
            warnings = sandbox_warnings_from_proto(resp.warnings)
            self.warnings = warnings
            emit_warnings(warnings, self._client._warning_handler, stacklevel=4)
        except Exception as err:
            raise map_rpc_error(err) from err

    async def update_tags(self, *tags: str) -> None:
        await self.update(tags=list(tags))

    async def rotate_github_token(self, token: str) -> None:
        """Update API then Git credentials sequentially; errors identify partial completion."""
        inputs = github_injection_credentials(token)
        for i, input in enumerate(inputs):
            try:
                await self.set_injection_credential(input)
            except (Exception, asyncio.CancelledError) as err:
                partial = f" ({inputs[0].name} already rotated)" if i > 0 else ""
                err.args = (f"rotate {input.name} failed{partial}: {err}",)
                raise

    async def set_injection_credential(
        self, input: InjectionCredentialInput, expected_revision: int | None = None,
    ) -> InjectionCredentialMetadata:
        req = credentials_pb.SetSessionInjectionCredentialRequest(
            session_id=self.id, credential=injection_input(input),
            expected_revision=injection_revision(expected_revision),
        )
        try:
            result = await self._client._rpc.set_session_injection_credential(req)
            return injection_metadata(result.credential)
        except Exception as err:
            raise safe_injection_error(err) from None

    async def revoke_injection_credential(
        self, name: str, expected_revision: int | None = None,
    ) -> InjectionCredentialMetadata:
        req = credentials_pb.RevokeSessionInjectionCredentialRequest(
            session_id=self.id, name=name, expected_revision=injection_revision(expected_revision),
        )
        try:
            result = await self._client._rpc.revoke_session_injection_credential(req)
            return injection_metadata(result.credential)
        except Exception as err:
            raise safe_injection_error(err) from None

    async def refresh_secrets(self) -> SecretsRefresh:
        """Re-delivers the session's secret bindings at the workspace's current versions and restarts its
        managed runtime. Processes started before the refresh keep their old values."""
        try:
            resp = await self._client._rpc.refresh_session_secrets(pb.RefreshSessionSecretsRequest(session_id=self.id))
        except Exception as err:
            raise map_rpc_error(err) from err
        return SecretsRefresh(
            changed=resp.changed,
            versions=[
                SecretVersion(
                    secret_name=v.secret_name,
                    version=v.version,
                    environment_key=v.environment_key,
                    file_path=v.file_path,
                )
                for v in resp.versions
            ],
            workflow_id=resp.workflow_id,
        )

    async def update_ssh_authorized_keys(self, keys: list[str]) -> None:
        req = pb.UpdateSSHAuthorizedKeysRequest(session_id=self.id)
        req.ssh_authorized_keys.extend(keys)
        try:
            await self._client._rpc.update_ssh_authorized_keys(req)
        except Exception as err:
            raise map_rpc_error(err) from err

    async def pause(self) -> None:
        """Pause the sandbox. Its paused state is deleted, even for sticky sandboxes, at info.pause_expires_at; take a snapshot while it runs to keep it longer."""
        # Accept asynchronously and poll, so gateways cannot cut a long-held RPC.
        await self._pause(async_=True)
        if self.state != "PAUSED":
            await self.wait_paused()

    async def pause_async(self) -> None:
        await self._pause(async_=True)

    async def _pause(self, *, async_: bool) -> None:
        req = pb.PauseSessionRequest(session_id=self.id)
        setattr(req, "async", async_)
        try:
            resp = await self._client._rpc.pause_session(req)
            info = sandbox_info(resp.session)
        except Exception as err:
            raise map_rpc_error(err) from err
        await self._reset_data_plane(info=info)

    async def resume(self) -> None:
        """Resume and return once the sandbox is RUNNING; joins a resume already in flight.

        Raises ResumeWaitTimeoutError if the client timeout passes first; the resume may still land.
        Retries UnavailableError, such as a paused source still being torn down, for up to 60s.
        """
        await self._resume(async_=False, automatic=False)

    async def resume_async(self) -> None:
        """Return once the resume is accepted; use wait_resumed to observe RUNNING."""
        await self._resume(async_=True, automatic=False)

    async def _resume(self, *, async_: bool, automatic: bool) -> None:
        req = pb.ResumeSessionRequest(session_id=self.id)
        setattr(req, "async", async_)
        deadline = time.monotonic() + _RESUME_RETRY_BUDGET
        delay = _RESUME_RETRY_INITIAL_DELAY
        while True:
            if automatic and self._data_plane_closed:
                raise RuntimeError("sandbox session handle closed or released")
            try:
                resp = await self._client._rpc.resume_session(req)
                break
            except Exception as err:
                mapped = map_rpc_error(err)
                # The deadline ends the wait for RUNNING, not necessarily the resume.
                if not async_ and isinstance(mapped, CommandTimeoutError):
                    raise ResumeWaitTimeoutError(
                        f"sandbox {self.id} did not resume before the deadline; it may still be "
                        "resuming, call wait_resumed to keep waiting"
                    ) from err
                remaining = deadline - time.monotonic()
                if not isinstance(mapped, UnavailableError) or remaining <= 0:
                    raise mapped from err
                await asyncio.sleep(min(delay, remaining))
                delay = min(delay * 2, _RESUME_RETRY_MAX_DELAY)
        # A resume may move the session to a different host.
        await self._reset_data_plane(info=sandbox_info(resp.session), automatic=automatic)

    async def fork(
        self, *, count: int = 1, name_prefix: str | None = None, wait: bool = False
    ) -> list["AsyncSandbox"]:
        """Fork ``count`` children from RUNNING memory/disk while the parent continues.
        Workspace policy caps count (default 10); partial failures raise ForkFailedError."""
        req = pb.ForkSessionRequest(
            session_id=self.id, count=count, name_prefix=name_prefix or "", wait=wait
        )
        try:
            resp = await self._client._rpc.fork_session(req)
        except Exception as err:
            raise map_fork_error(err, self._fork_child) from err
        return [self._fork_child(session) for session in resp.sessions]

    def _fork_child(self, session) -> "AsyncSandbox":
        return AsyncSandbox(self._client, sandbox_info(session))

    async def extend(self, additional: float | int | object) -> None:
        dur = duration(additional)
        generation = self._data_plane_generation
        try:
            resp = await self._client._rpc.extend_session(
                pb.ExtendSessionRequest(session_id=self.id, additional_duration=dur)
            )
            await self._apply_update(sandbox_info(resp.session), generation)
        except Exception as err:
            raise map_rpc_error(err) from err

    async def expose_port(
        self,
        port: int,
        *,
        ttl: float | int | object | None = None,
        slug: str | None = None,
    ) -> ExposedPort:
        req = pb.ExposePortRequest(session_id=self.id, port=port)
        ttl_seconds = seconds(ttl)
        if ttl_seconds and ttl_seconds > 0:
            expires_at = datetime.now(timezone.utc) + timedelta(seconds=ttl_seconds)
            req.expires_at.FromDatetime(expires_at)
        if slug:
            req.slug = slug
        try:
            return exposed_port(await self._client._rpc.expose_port(req))
        except Exception as err:
            raise map_rpc_error(err) from err

    async def unexpose_port(self, port: int) -> None:
        try:
            await self._client._rpc.unexpose_port(
                pb.UnexposePortRequest(session_id=self.id, port=port)
            )
        except Exception as err:
            raise map_rpc_error(err) from err

    async def list_exposed_ports(self) -> list[ExposedPort]:
        try:
            resp = await self._client._rpc.list_exposed_ports(
                pb.ListExposedPortsRequest(session_id=self.id)
            )
            # The shared converter also carries the wildcard fields, keeping this
            # consistent with expose_port.
            return [exposed_port(item) for item in resp.ports]
        except Exception as err:
            raise map_rpc_error(err) from err

    async def attach_volume(
        self, volume_id: str, mount_path: str, *, read_only: bool = False
    ) -> None:
        try:
            await self._client._rpc.attach_volume(
                pb.AttachVolumeRequest(
                    session_id=self.id,
                    volume=pb.VolumeMount(
                        volume_id=volume_id, mount_path=mount_path, readonly=read_only
                    ),
                )
            )
            mounts = list(self._info.volume_mounts)
            mounts.append(
                VolumeMount(
                    volume_id=volume_id, mount_path=mount_path, read_only=read_only
                )
            )
            self._info = dataclasses.replace(self._info, volume_mounts=tuple(mounts))
        except Exception as err:
            raise map_rpc_error(err) from err

    async def detach_volume(
        self, volume_id: str, *, force: bool = False, wait: float = 120
    ) -> None:
        """``force`` unplugs an attached volume the guest cannot unmount (writes the guest has
        not flushed are lost). It never releases a ``SYNC_PENDING`` attachment; wait for sync
        back to finish or request operator recovery.

        Raises ``VolumeDetachWaitTimeoutError``, a ``TimeoutError``, when the detach has not
        finished after ``wait`` seconds. ``wait=0`` returns as soon as the detach is accepted."""
        try:
            await self._client._rpc.detach_volume(
                pb.DetachVolumeRequest(
                    session_id=self.id, volume_id=volume_id, force_detach=force
                )
            )
        except Exception as err:
            raise map_rpc_error(err) from err

        deadline = time.monotonic() + wait
        while wait > 0:
            await self.refresh()
            if self._is_volume_detached(volume_id):
                return
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                raise VolumeDetachWaitTimeoutError(
                    f"timeout waiting for volume {volume_id} to detach from sandbox {self.id}; "
                    "the detach is still in progress, call refresh() to see when it finishes"
                )
            await asyncio.sleep(min(0.5, remaining))
        mounts = tuple(
            mount for mount in self._info.volume_mounts if mount.volume_id != volume_id
        )
        self._info = dataclasses.replace(self._info, volume_mounts=mounts)

    async def list_storage_mounts(self) -> list[StorageMount]:
        try:
            response = await self._client._rpc.list_storage_mounts(
                pb.ListStorageMountsRequest(session_id=self.id)
            )
            return [_storage.mount_from_proto(mount) for mount in response.mounts]
        except Exception as err:
            raise map_rpc_error(err) from err

    async def attach_storage_mount(self, mount: StorageMountSpec | dict) -> StorageMount:
        """Mount a storage connection into this running sandbox; returns once it is mounted or failed."""
        try:
            response = await self._client._rpc.attach_storage_mount(
                pb.AttachStorageMountRequest(session_id=self.id, mount=_storage.mount_spec(mount))
            )
            return _storage.mount_from_proto(response.mount)
        except Exception as err:
            raise map_rpc_error(err) from err

    async def detach_storage_mount(self, mount_id: str) -> None:
        try:
            await self._client._rpc.detach_storage_mount(
                pb.DetachStorageMountRequest(session_id=self.id, mount_id=mount_id)
            )
        except Exception as err:
            raise map_rpc_error(err) from err

    def _is_volume_detached(self, volume_id: str) -> bool:
        matches = [
            mount for mount in self._info.volume_mounts if mount.volume_id == volume_id
        ]
        return not matches or all(mount.state == "DETACHED" for mount in matches)

    async def snapshot(
        self, *, name: str | None = None, wait: bool = True, timeout: float = 300
    ):
        if wait:
            return await self._client.snapshots.create_and_wait(
                self.id, timeout=timeout, name=name
            )
        return await self._client.snapshots.create(self.id, name=name)

    async def _git_operation(self, operation: str, args: dict[str, str]) -> str:
        try:
            resp = await self._client._rpc.git_operation(
                pb.GitOperationRequest(
                    session_id=self.id, operation=operation, args=args
                )
            )
            return resp.output
        except Exception as err:
            raise map_rpc_error(err) from err

    async def issue_ssh_cert(
        self, public_key: str, *, ttl: float | None = None
    ) -> "SSHCert":
        from ..models import SSHCert  # noqa: F401

        return await self._client.issue_ssh_cert(self.id, public_key, ttl=ttl)

    async def ssh(self, *, gateway_url: str | None = None) -> "AsyncSSHConn":
        return await self._client.ssh(self.id, gateway_url=gateway_url)

    async def dial(
        self, unix_socket_path: str, *, connect_timeout: float | None = None
    ) -> "AsyncDialConn":
        from .dial import open_dial_conn

        rpc = await self._session_rpc()
        timeout_ms = int(connect_timeout * 1000) if connect_timeout is not None else 0
        return await open_dial_conn(
            rpc, self.id, unix_socket_path, connect_timeout_ms=timeout_ms
        )

    async def expose_host_port(
        self,
        host_addr: str,
        *,
        sandbox_bind_address: str = "",
        sandbox_port: int = 0,
        host_dial_target_label: str = "",
    ) -> "AsyncHostPortTunnel":
        from .tunnel import open_host_port_tunnel

        rpc = await self._session_rpc()
        return await open_host_port_tunnel(
            rpc,
            self.id,
            host_addr,
            sandbox_bind_address=sandbox_bind_address,
            sandbox_port=sandbox_port,
            host_dial_target_label=host_dial_target_label,
        )

    async def expose_host_port_resilient(
        self,
        host_addr: str,
        *,
        sandbox_bind_address: str = "",
        sandbox_port: int = 0,
        host_dial_target_label: str = "",
        initial_backoff: float = 0.25,
        max_backoff: float = 10.0,
    ) -> "AsyncResilientHostPortTunnel":
        from .tunnel import open_resilient_host_port_tunnel

        rpc = await self._session_rpc()
        return await open_resilient_host_port_tunnel(
            rpc,
            self.id,
            host_addr,
            sandbox_bind_address=sandbox_bind_address,
            sandbox_port=sandbox_port,
            host_dial_target_label=host_dial_target_label,
            initial_backoff=initial_backoff,
            max_backoff=max_backoff,
        )
