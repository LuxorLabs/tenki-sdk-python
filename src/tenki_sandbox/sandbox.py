from __future__ import annotations

from .github_token import github_injection_credentials

from .injection_credentials import InjectionCredentialInput, InjectionCredentialMetadata, credentials_pb, injection_input, injection_metadata, injection_revision, safe_injection_error

import dataclasses
import threading
import time
from datetime import datetime, timedelta, timezone
from typing import Sequence

from . import _storage, constants
from ._convert import exposed_port, sandbox_info
from ._pb import pb
from .constants import DEFAULT_UPLOAD_IDLE_TIMEOUT, DEFAULT_UPLOAD_RETRIES
from ._time import duration, seconds
from .data_plane import (
    DataPlaneCredentialManager,
    GrpcDataPlaneRPC,
    _credential_error_is_retryable,
    _DataPlaneEndpointHints,
)
from .errors import (
    FILE_USER_UNSUPPORTED,
    RUN_AS_USER_UNSUPPORTED,
    CapabilityUnavailableError,
    CommandTimeoutError,
    PauseFailedError,
    PauseWaitCancelledError,
    ResumeFailedError,
    ResumeWaitCancelledError,
    ResumeWaitTimeoutError,
    VolumeDetachWaitTimeoutError,
    SessionNotFoundError,
    UnavailableError,
    WaitReadyFailedError,
    _SessionTerminalStateError,
    map_fork_error,
    map_rpc_error,
)
from .fs import SandboxFS
from .git import SandboxGit
from .models import (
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
from .process import _DATA_PLANE_READY_TIMEOUT, _validate_max_output_bytes, check_run_user, Process, _rpc_error_message
from .secret_files import RuntimeSecretFile
from .template_spec import TemplateSpec
from .warning import (
    SandboxWarning,
    WarningHandler,
    default_warning_handler,
    emit_warnings,
    sandbox_warnings_from_proto,
)


class _SessionRPC:
    """Defers RPC resolution so fs picks up a data plane bootstrapped after init."""

    def __init__(self, sandbox: "Sandbox") -> None:
        self._sandbox = sandbox

    def __getattr__(self, name: str):
        return getattr(self._sandbox._session_rpc, name)


class Sandbox:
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
        self._data_plane_endpoint_hints = _DataPlaneEndpointHints()
        self._data_plane_lock = threading.RLock()
        self._data_plane_credentials = None
        # The current credential's word that the sandbox's host honours a named exec user.
        self._run_as_user_supported = False
        self._file_user_supported = False
        self._data_plane_rpc = None
        self._data_plane_verified = False
        self._data_plane_from_hint = False
        self._data_plane_warm_started = False
        # Set by close(). A renewal or data-plane response that lands afterwards
        # must not re-arm the sandbox: without it a response in flight across
        # close revives both the renewal thread and a pooled channel for a
        # session that is already terminated.
        self._data_plane_closed = False
        # _close_lock serializes close() so concurrent callers issue one
        # TerminateSession; _close_done short-circuits every call after the
        # first that succeeds, while a failed close stays retryable.
        self._close_lock = threading.RLock()
        self._close_done = False
        self._released = False
        self._apply_data_plane_response(
            data_plane_endpoint, data_plane_credential, data_plane_route_status
        )
        self.fs = SandboxFS(_SessionRPC(self), info.id, self._require_file_user, sandbox=self)
        self.git = SandboxGit(self)

    @property
    def _session_rpc(self):
        return self._ensure_data_plane() or self._client._rpc

    def _apply_data_plane_response(
        self,
        endpoint: str = "",
        credential=None,
        route_status=None,
        *,
        from_hint: bool = False,
    ) -> None:
        if route_status == pb.DATA_PLANE_ROUTE_STATUS_FAILED:
            return
        if credential is not None:
            self._run_as_user_supported = bool(credential.run_as_user_supported)
            self._file_user_supported = bool(credential.file_user_supported)
        endpoint = (endpoint or "").strip()
        with self._data_plane_lock:
            # A terminated sandbox must not acquire a transport or a renewal
            # thread, however late the response that got here.
            if self._data_plane_closed:
                return
            if credential is not None and self._data_plane_credentials is None:
                self._data_plane_credentials = DataPlaneCredentialManager(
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
                self._data_plane_rpc.close()
            if credential is not None and self._data_plane_credentials is not None:
                self._data_plane_credentials.stop()
            if credential is not None or self._data_plane_credentials is None:
                self._data_plane_credentials = DataPlaneCredentialManager(
                    self, credential, endpoint
                )
            # A credential the engine returned before the endpoint was known is
            # unbound; this endpoint adopts it. One already bound to another
            # node is left alone and the transport refuses to send it here.
            self._data_plane_credentials.adopt_endpoint(endpoint)
            self._data_plane_rpc = GrpcDataPlaneRPC(
                endpoint, self._data_plane_credentials, self.id
            )
            self._data_plane_from_hint = from_hint
            self._data_plane_verified = (
                route_status == pb.DATA_PLANE_ROUTE_STATUS_VERIFIED
            )
            warm_target = None if self._data_plane_verified else self._data_plane_rpc
        if warm_target is not None:
            self._start_data_plane_warm(warm_target)

    def _start_data_plane_warm(self, rpc) -> None:
        # Open the connection so the first real op skips the handshake; the probe may be rejected for want of a credential, so this must not set _data_plane_verified.
        if self._data_plane_warm_started:
            return
        self._data_plane_warm_started = True

        def _warm() -> None:
            try:
                rpc.stat(
                    pb.StatRequest(session_id=self.id, path="/home/tenki"),
                    metadata=(("x-tenki-dataplane-probe", "warmup"),),
                )
            except Exception:
                pass

        threading.Thread(target=_warm, name="tenki-dp-warm", daemon=True).start()

    def _ensure_data_plane(self, *, verify_serving: bool = True):
        # CreateSessionResponse returns the endpoint empty pre-provision; bootstrap
        # via CreateSessionCredential on first data-plane use (mirrors the Go SDK).
        with self._data_plane_lock:
            if self._data_plane_closed:
                raise RuntimeError("sandbox session handle closed or released")
            if self._data_plane_rpc is None:
                if (
                    self._data_plane_credentials is not None
                    and self._data_plane_credentials.current()
                ):
                    endpoint = self._data_plane_endpoint_hints.resolve(
                        self._renew_data_plane
                    )
                else:
                    endpoint = self._renew_data_plane()
                if not endpoint:
                    return None
                if self._data_plane_rpc is None:
                    self._apply_data_plane_response(endpoint, from_hint=True)
            elif self._credential_bound_elsewhere():
                # The session moved to another host after its credential was issued.
                self._renew_data_plane()
                if self._credential_bound_elsewhere():
                    return None
            if verify_serving and not self._data_plane_verified:
                try:
                    ensure_serving = getattr(
                        self._data_plane_rpc, "ensure_serving", None
                    )
                    if callable(ensure_serving):
                        ensure_serving(self.id)
                except Exception as err:
                    if self._data_plane_credentials is not None:
                        self._data_plane_credentials.stop()
                        self._data_plane_credentials = None
                    self._data_plane_rpc.close()
                    self._data_plane_rpc = None
                    self._data_plane_verified = False
                    self._data_plane_from_hint = False
                    raise map_rpc_error(err) from err
                self._data_plane_verified = True
            return self._data_plane_rpc

    def _credential_bound_elsewhere(self) -> bool:
        if self._data_plane_rpc is None or self._data_plane_credentials is None:
            return False
        _, bound = self._data_plane_credentials.current_for(
            getattr(self._data_plane_rpc, "endpoint", "")
        )
        return not bound

    def _require_run_as_user(self) -> None:
        self._require_host_support("_run_as_user_supported", RUN_AS_USER_UNSUPPORTED, "run")

    def _require_file_user(self, user: str | None) -> None:
        """Refuses a file call that names a user when the host would act on it as the session user."""
        if user:
            self._require_host_support("_file_user_supported", FILE_USER_UNSUPPORTED, "file")

    def _require_host_support(self, flag: str, message: str, primitive: str) -> None:
        """Refuses a named user before anything runs when the host would ignore it.

        A credential minted before placement says no, so it renews, waiting out a session that is still being placed
        (an error the engine marks retryable, or a NOT_READY route) the way the Go and TypeScript SDKs do.
        """
        if self._data_plane_closed:
            raise RuntimeError("sandbox session handle closed or released")
        if getattr(self, flag):
            return
        deadline = time.monotonic() + _DATA_PLANE_READY_TIMEOUT
        attempt = 0
        while True:
            try:
                resp = self._renew_data_plane_response()
            except Exception as err:
                remaining = deadline - time.monotonic()
                if remaining <= 0 or not _credential_error_is_retryable(err):
                    raise
            else:
                if self._data_plane_closed:
                    raise RuntimeError("sandbox session handle closed or released")
                if getattr(self, flag):
                    return
                status = resp.route_status if resp is not None else pb.DATA_PLANE_ROUTE_STATUS_UNSPECIFIED
                if status == pb.DATA_PLANE_ROUTE_STATUS_FAILED:
                    raise RuntimeError(
                        "sandbox data-plane endpoint unavailable "
                        f"(route status {pb.DataPlaneRouteStatus.Name(status)})"
                    )
                # The engine's own answer, not a remembered endpoint hint: NOT_READY with none means still placing.
                placing = (
                    status == pb.DATA_PLANE_ROUTE_STATUS_NOT_READY
                    and not resp.data_plane_endpoint.strip()
                )
                if not placing:
                    raise CapabilityUnavailableError(message, primitive=primitive)
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    raise RuntimeError(
                        "sandbox data-plane endpoint unavailable "
                        f"(route status {pb.DataPlaneRouteStatus.Name(status)} after waiting for placement)"
                    )
            attempt += 1
            time.sleep(min(0.05 * attempt, 0.75, max(remaining, 0)))

    def _renew_data_plane_response(self):
        """Mints a credential and applies it; None when the client has no credential RPC."""
        try:
            resp = self._client._rpc.create_session_credential(
                pb.CreateSessionCredentialRequest(session_id=self.id)
            )
        except AttributeError:
            return None
        except Exception as err:
            raise map_rpc_error(err) from err
        self._apply_data_plane_response(
            resp.data_plane_endpoint.strip(),
            resp.credential if resp.HasField("credential") else None,
            resp.route_status,
        )
        return resp

    def _renew_data_plane(self) -> str:
        resp = self._renew_data_plane_response()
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
        with self._data_plane_lock:
            return self._data_plane_rpc is rpc and not self._data_plane_verified

    def _mark_data_plane_serving(self, rpc) -> None:
        with self._data_plane_lock:
            if self._data_plane_rpc is rpc:
                self._data_plane_verified = True

    def _refresh_hinted_data_plane(self, rpc) -> None:
        with self._data_plane_lock:
            if self._data_plane_rpc is not rpc or not self._data_plane_from_hint:
                return
            self._renew_data_plane()

    def _reset_data_plane(self) -> None:
        with self._data_plane_lock:
            if self._data_plane_credentials is not None:
                self._data_plane_credentials.stop()
                self._data_plane_credentials = None
            if self._data_plane_rpc is not None:
                self._data_plane_rpc.close()
                self._data_plane_rpc = None
            self._data_plane_endpoint_hints.clear()
            self._data_plane_verified = False
            self._data_plane_from_hint = False

    @classmethod
    def create(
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
    ) -> "Sandbox":
        """Create a sandbox on a client this sandbox owns and closes.

        Accepts every ``Client`` connection argument and every ``Client.create``
        argument; see ``Client.create`` for resource bounds and egress rules.
        ``timeout`` is the client transport timeout, not the readiness budget;
        construct a client and call ``Client.create(timeout=...)`` to set that.
        """
        from .client import Client

        # timeout is the transport timeout here; Client.create's is the wait budget.
        client = Client(
            auth_token=auth_token,
            api_key=api_key,
            base_url=base_url,
            gateway_url=gateway_url,
            timeout=timeout,
            upload_idle_timeout=upload_idle_timeout,
            upload_retries=upload_retries,
            warning_handler=warning_handler,
        )
        try:
            return client.create(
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
            client.close()
            raise

    def __repr__(self) -> str:
        return f"Sandbox(id={self.id!r}, name={self.name!r}, state={self.state!r})"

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

    def __enter__(self) -> "Sandbox":
        return self

    def __exit__(self, exc_type, exc, tb) -> None:
        if not self._detached:
            self.close()
        if self._owns_client:
            self._client.close()

    def detach(self) -> None:
        self._detached = True

    def refresh(self) -> SandboxInfo:
        self._info = self._client.get(self.id).info
        return self._info

    def metrics(self, *, window: float | int | object | None = None) -> SessionMetrics:
        return self._client.get_session_metrics(self.id, window=window)

    def cost(self) -> SessionCost:
        return self._client.get_session_cost(self.id)

    def wait_ready(self, timeout: float = 180) -> None:
        deadline = time.monotonic() + timeout
        try:
            self._wait_ready_stream(timeout)
            return
        except Exception as err:
            if not _is_retryable_wait_stream_error(err) or time.monotonic() >= deadline:
                if hasattr(err, "code"):
                    raise map_rpc_error(err) from err
                raise
        self._wait_ready_poll(max(0, deadline - time.monotonic()))

    def _wait_ready_stream(self, timeout: float) -> None:
        for resp in self._client._rpc.wait_session(
            pb.WaitSessionRequest(session_id=self.id), timeout=timeout
        ):
            self._info = sandbox_info(resp.session)
            self._apply_data_plane_response(
                resp.data_plane_endpoint,
                resp.credential if resp.HasField("credential") else None,
                resp.route_status,
            )
            if self.state == "RUNNING":
                return
            if self.state in {"TERMINATING", "TERMINATED"}:
                raise _SessionTerminalStateError(f"sandbox entered terminal state: {self.state}")
        if self.state == "RUNNING":
            return
        if self.state in {"TERMINATING", "TERMINATED"}:
            raise _SessionTerminalStateError(f"sandbox entered terminal state: {self.state}")
        raise _WaitStreamEndedError(f"readiness stream ended before sandbox {self.id} became ready")

    def _wait_ready_poll(self, timeout: float) -> None:
        deadline = time.monotonic() + timeout
        last_err: Exception | None = None
        while True:
            try:
                resp = self._client._rpc.get_session(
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
            time.sleep(min(0.5, max(0.0, deadline - time.monotonic())))
        raise _wait_ready_timeout(self.id, last_err)

    def wait_paused(
        self,
        timeout: float = 180,
        *,
        cancel_event: threading.Event | None = None,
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
                self.refresh()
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
            if cancel_event is not None:
                if cancel_event.wait(delay):
                    raise PauseWaitCancelledError(
                        f"wait for sandbox {self.id} to pause cancelled locally"
                    )
            else:
                time.sleep(delay)
        raise TimeoutError(f"timeout waiting for sandbox {self.id} to pause")

    def wait_resumed(
        self,
        timeout: float = 180,
        *,
        cancel_event: threading.Event | None = None,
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
                self.refresh()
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
            if cancel_event is not None:
                if cancel_event.wait(0.5):
                    raise ResumeWaitCancelledError(
                        f"wait for sandbox {self.id} to resume cancelled locally"
                    )
            else:
                time.sleep(0.5)
        raise ResumeWaitTimeoutError(
            f"timeout waiting for sandbox {self.id} to resume; it may still be resuming, "
            "call wait_resumed to keep waiting"
        )

    def start(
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
    ) -> Process:
        _validate_max_output_bytes(max_output_bytes)
        check_run_user(user, privileged)
        if user:
            self._require_run_as_user()
        rpc = self._ensure_data_plane(verify_serving=False)
        if rpc is None:
            raise RuntimeError("sandbox data-plane endpoint unavailable")
        return Process(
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

    def exec(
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
        proc = self.start(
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
        proc.stdout.cancel()
        proc.stderr.cancel()
        if input is None:
            proc.close_stdin()
        result = proc.wait()
        if check:
            result.check()
        return result

    def shell(self, command: str, **kwargs) -> CommandResult:
        """Run ``command`` through a login shell.

        A login shell sources the guest's startup files, so a ``cd`` in
        ``~/.bashrc`` or ``~/.profile`` runs before ``command`` and wins over
        ``cwd``. Call ``exec("bash", "-c", command)`` when the directory must hold.
        """
        return self.exec("bash", "-lc", command, **kwargs)

    def release(self) -> None:
        # Permanently free the local data plane without terminating the sandbox.
        with self._close_lock:
            self._released = True
            self._detached = True
            with self._data_plane_lock:
                self._data_plane_closed = True
            self._reset_data_plane()

    def close(self) -> None:
        """Terminate this sandbox.

        Idempotent and safe to call concurrently: the first successful call
        terminates and every later one is a no-op. A call that fails leaves the
        sandbox closeable again, so a caller can retry.
        """
        with self._close_lock:
            if self._close_done:
                return
            # Latch the data plane shut and stop renewal before terminating, so
            # a response in flight cannot revive either.
            with self._data_plane_lock:
                self._data_plane_closed = True
            self._reset_data_plane()
            try:
                resp = self._client._rpc.terminate_session(
                    pb.TerminateSessionRequest(session_id=self.id)
                )
            except Exception as err:
                # Let a failed close be retried.
                with self._data_plane_lock:
                    self._data_plane_closed = self._released
                raise map_rpc_error(err) from err
            self._close_done = True
            if resp.session:
                self._info = sandbox_info(resp.session)

    terminate = close

    def close_if_open(self) -> None:
        if self.state not in {"TERMINATING", "TERMINATED"}:
            self.close()

    def update(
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
            normalized = [t.strip().lower() for t in tags if t.strip()]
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
        try:
            resp = self._client._rpc.update_session(req)
            if resp.session:
                self._info = sandbox_info(resp.session)
            warnings = sandbox_warnings_from_proto(resp.warnings)
            self.warnings = warnings
            emit_warnings(warnings, self._client._warning_handler, stacklevel=4)
        except Exception as err:
            raise map_rpc_error(err) from err

    def update_tags(self, *tags: str) -> None:
        self.update(tags=list(tags))

    def rotate_github_token(self, token: str) -> None:
        """Update API then Git credentials sequentially; errors identify partial completion."""
        inputs = github_injection_credentials(token)
        for i, input in enumerate(inputs):
            try:
                self.set_injection_credential(input)
            except Exception as err:
                partial = f" ({inputs[0].name} already rotated)" if i > 0 else ""
                err.args = (f"rotate {input.name} failed{partial}: {err}",)
                raise

    def set_injection_credential(
        self, input: InjectionCredentialInput, expected_revision: int | None = None,
    ) -> InjectionCredentialMetadata:
        req = credentials_pb.SetSessionInjectionCredentialRequest(
            session_id=self.id, credential=injection_input(input),
            expected_revision=injection_revision(expected_revision),
        )
        try:
            result = self._client._rpc.set_session_injection_credential(req)
            return injection_metadata(result.credential)
        except Exception as err:
            raise safe_injection_error(err) from None

    def revoke_injection_credential(
        self, name: str, expected_revision: int | None = None,
    ) -> InjectionCredentialMetadata:
        req = credentials_pb.RevokeSessionInjectionCredentialRequest(
            session_id=self.id, name=name, expected_revision=injection_revision(expected_revision),
        )
        try:
            result = self._client._rpc.revoke_session_injection_credential(req)
            return injection_metadata(result.credential)
        except Exception as err:
            raise safe_injection_error(err) from None

    def refresh_secrets(self) -> SecretsRefresh:
        """Re-delivers the session's secret bindings at the workspace's current versions and restarts its
        managed runtime. Processes started before the refresh keep their old values."""
        try:
            resp = self._client._rpc.refresh_session_secrets(pb.RefreshSessionSecretsRequest(session_id=self.id))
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

    def update_ssh_authorized_keys(self, keys: list[str]) -> None:
        req = pb.UpdateSSHAuthorizedKeysRequest(session_id=self.id)
        req.ssh_authorized_keys.extend(keys)
        try:
            self._client._rpc.update_ssh_authorized_keys(req)
        except Exception as err:
            raise map_rpc_error(err) from err

    def pause(self) -> None:
        """Pause the sandbox. Its paused state is deleted, even for sticky sandboxes, at info.pause_expires_at; take a snapshot while it runs to keep it longer."""
        # Accept asynchronously and poll, so gateways cannot cut a long-held RPC.
        self._pause(async_=True)
        if self.state != "PAUSED":
            self.wait_paused()

    def pause_async(self) -> None:
        self._pause(async_=True)

    def _pause(self, *, async_: bool) -> None:
        req = pb.PauseSessionRequest(session_id=self.id)
        setattr(req, "async", async_)
        try:
            resp = self._client._rpc.pause_session(req)
            self._info = sandbox_info(resp.session)
        except Exception as err:
            raise map_rpc_error(err) from err
        self._reset_data_plane()

    def resume(self) -> None:
        """Resume and return once the sandbox is RUNNING; joins a resume already in flight.

        Raises ResumeWaitTimeoutError if the client timeout passes first; the resume may still land.
        Retries UnavailableError, such as a paused source still being torn down, for up to 60s.
        """
        self._resume(async_=False)

    def resume_async(self) -> None:
        """Return once the resume is accepted; use wait_resumed to observe RUNNING."""
        self._resume(async_=True)

    def _resume(self, *, async_: bool) -> None:
        req = pb.ResumeSessionRequest(session_id=self.id)
        setattr(req, "async", async_)
        deadline = time.monotonic() + _RESUME_RETRY_BUDGET
        delay = _RESUME_RETRY_INITIAL_DELAY
        while True:
            try:
                resp = self._client._rpc.resume_session(req)
                self._info = sandbox_info(resp.session)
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
                time.sleep(min(delay, remaining))
                delay = min(delay * 2, _RESUME_RETRY_MAX_DELAY)
        # The session may resume on a different host; re-bootstrap on next use.
        self._reset_data_plane()

    def fork(
        self, *, count: int = 1, name_prefix: str | None = None, wait: bool = False
    ) -> list["Sandbox"]:
        """Fork ``count`` children from RUNNING memory/disk while the parent continues.
        Workspace policy caps count (default 10); partial failures raise ForkFailedError."""
        req = pb.ForkSessionRequest(
            session_id=self.id, count=count, name_prefix=name_prefix or "", wait=wait
        )
        try:
            resp = self._client._rpc.fork_session(req)
        except Exception as err:
            raise map_fork_error(err, self._fork_child) from err
        return [self._fork_child(session) for session in resp.sessions]

    def _fork_child(self, session) -> "Sandbox":
        return Sandbox(self._client, sandbox_info(session))

    def extend(self, additional: float | int | object) -> None:
        dur = duration(additional)
        try:
            resp = self._client._rpc.extend_session(
                pb.ExtendSessionRequest(session_id=self.id, additional_duration=dur)
            )
            self._info = sandbox_info(resp.session)
        except Exception as err:
            raise map_rpc_error(err) from err

    def expose_port(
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
            return exposed_port(self._client._rpc.expose_port(req))
        except Exception as err:
            raise map_rpc_error(err) from err

    def unexpose_port(self, port: int) -> None:
        try:
            self._client._rpc.unexpose_port(
                pb.UnexposePortRequest(session_id=self.id, port=port)
            )
        except Exception as err:
            raise map_rpc_error(err) from err

    def list_exposed_ports(self) -> list[ExposedPort]:
        try:
            resp = self._client._rpc.list_exposed_ports(
                pb.ListExposedPortsRequest(session_id=self.id)
            )
            # The shared converter carries the wildcard fields.
            return [exposed_port(item) for item in resp.ports]
        except Exception as err:
            raise map_rpc_error(err) from err

    def attach_volume(
        self, volume_id: str, mount_path: str, *, read_only: bool = False
    ) -> None:
        try:
            self._client._rpc.attach_volume(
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

    def detach_volume(
        self, volume_id: str, *, force: bool = False, wait: float = 120
    ) -> None:
        """``force`` unplugs an attached volume the guest cannot unmount (writes the guest has
        not flushed are lost). It never releases a ``SYNC_PENDING`` attachment; wait for sync
        back to finish or request operator recovery.

        Raises ``VolumeDetachWaitTimeoutError``, a ``TimeoutError``, when the detach has not
        finished after ``wait`` seconds. ``wait=0`` returns as soon as the detach is accepted."""
        try:
            self._client._rpc.detach_volume(
                pb.DetachVolumeRequest(
                    session_id=self.id, volume_id=volume_id, force_detach=force
                )
            )
        except Exception as err:
            raise map_rpc_error(err) from err

        deadline = time.monotonic() + wait
        while wait > 0:
            self.refresh()
            if self._is_volume_detached(volume_id):
                return
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                raise VolumeDetachWaitTimeoutError(
                    f"timeout waiting for volume {volume_id} to detach from sandbox {self.id}; "
                    "the detach is still in progress, call refresh() to see when it finishes"
                )
            time.sleep(min(0.5, remaining))
        mounts = tuple(
            mount for mount in self._info.volume_mounts if mount.volume_id != volume_id
        )
        self._info = dataclasses.replace(self._info, volume_mounts=mounts)

    def list_storage_mounts(self) -> list[StorageMount]:
        try:
            response = self._client._rpc.list_storage_mounts(
                pb.ListStorageMountsRequest(session_id=self.id)
            )
            return [_storage.mount_from_proto(mount) for mount in response.mounts]
        except Exception as err:
            raise map_rpc_error(err) from err

    def attach_storage_mount(self, mount: StorageMountSpec | dict) -> StorageMount:
        """Mount a storage connection into this running sandbox; returns once it is mounted or failed."""
        try:
            response = self._client._rpc.attach_storage_mount(
                pb.AttachStorageMountRequest(session_id=self.id, mount=_storage.mount_spec(mount))
            )
            return _storage.mount_from_proto(response.mount)
        except Exception as err:
            raise map_rpc_error(err) from err

    def detach_storage_mount(self, mount_id: str) -> None:
        try:
            self._client._rpc.detach_storage_mount(
                pb.DetachStorageMountRequest(session_id=self.id, mount_id=mount_id)
            )
        except Exception as err:
            raise map_rpc_error(err) from err

    def _is_volume_detached(self, volume_id: str) -> bool:
        matches = [
            mount for mount in self._info.volume_mounts if mount.volume_id == volume_id
        ]
        return not matches or all(mount.state == "DETACHED" for mount in matches)

    def snapshot(
        self, *, name: str | None = None, wait: bool = True, timeout: float = 300
    ):
        if wait:
            return self._client.snapshots.create_and_wait(
                self.id, timeout=timeout, name=name
            )
        return self._client.snapshots.create(self.id, name=name)

    def _git_operation(self, operation: str, args: dict[str, str]) -> str:
        try:
            resp = self._client._rpc.git_operation(
                pb.GitOperationRequest(
                    session_id=self.id, operation=operation, args=args
                )
            )
            return resp.output
        except Exception as err:
            raise map_rpc_error(err) from err

    def ssh(self, *, gateway_url: str | None = None) -> "SSHConn":
        from .ssh import SSHConn  # noqa: F401

        return self._client.ssh(self.id, gateway_url=gateway_url)

    def issue_ssh_cert(
        self,
        public_key: str,
        *,
        ttl: float | None = None,
    ) -> "SSHCert":
        from .models import SSHCert  # noqa: F401

        return self._client.issue_ssh_cert(self.id, public_key, ttl=ttl)

    def dial(
        self, unix_socket_path: str, *, connect_timeout: float | None = None
    ) -> "DialConn":
        from .dial import open_dial_conn

        timeout_ms = int(connect_timeout * 1000) if connect_timeout is not None else 0
        return open_dial_conn(
            self._session_rpc, self.id, unix_socket_path, connect_timeout_ms=timeout_ms
        )

    def expose_host_port(
        self,
        host_addr: str,
        *,
        sandbox_bind_address: str = "",
        sandbox_port: int = 0,
        host_dial_target_label: str = "",
    ) -> "HostPortTunnel":
        from .tunnel import open_host_port_tunnel

        return open_host_port_tunnel(
            self._session_rpc,
            self.id,
            host_addr,
            sandbox_bind_address=sandbox_bind_address,
            sandbox_port=sandbox_port,
            host_dial_target_label=host_dial_target_label,
        )

    def expose_host_port_resilient(
        self,
        host_addr: str,
        *,
        sandbox_bind_address: str = "",
        sandbox_port: int = 0,
        host_dial_target_label: str = "",
        initial_backoff: float = 0.25,
        max_backoff: float = 10.0,
    ) -> "ResilientHostPortTunnel":
        from .tunnel import open_resilient_host_port_tunnel

        return open_resilient_host_port_tunnel(
            self._session_rpc,
            self.id,
            host_addr,
            sandbox_bind_address=sandbox_bind_address,
            sandbox_port=sandbox_port,
            host_dial_target_label=host_dial_target_label,
            initial_backoff=initial_backoff,
            max_backoff=max_backoff,
        )


class _WaitStreamEndedError(TimeoutError):
    pass


# Connection-level HTTP/2 failures that clients report under any code.
# Keep these markers in sync with the Go and TypeScript SDKs.
_WAIT_CONNECTION_MARKERS = (
    "refused_stream",
    "refused stream",
    "goaway",
    "too_many_pings",
    "enhance_your_calm",
)

# Markers for HTTP/2 and proxy failures across connect-go, connect-node and grpc-core.
_WAIT_TRANSPORT_MARKERS = (
    "http2:",
    "rst_stream",
    "stream reset",
    "stream error",
    "stream removed",
    "stream closed",
    "internal_error",
    "econnreset",
    "connection reset",
    "connection lost",
    "i/o timeout",
    "socket closed",
    "socket hang up",
    "unexpected eof",
    "missing status",
    "no grpc-status trailer",
    "incomplete envelope",
    "server closed",
    "transport closing",
    "timeout awaiting response headers",
    "upstream request timeout",
)


def _wait_error_chain(err: BaseException) -> list[BaseException]:
    chain: list[BaseException] = []
    current: BaseException | None = err
    while current is not None and len(chain) < 4 and all(current is not seen for seen in chain):
        chain.append(current)
        current = current.__cause__
    return chain


def _rpc_code_name(err: BaseException) -> str | None:
    code_fn = getattr(err, "code", None)
    if not callable(code_fn):
        return None
    try:
        code = code_fn()
    except Exception:
        return None
    return getattr(code, "name", str(code))


def _wait_error_code(chain: list[BaseException]) -> str | None:
    # Unary errors arrive mapped to SandboxError with the gRPC error as their cause.
    return next((name for name in map(_rpc_code_name, chain) if name), None)


def _is_transient_wait_error(err: Exception) -> bool:
    chain = _wait_error_chain(err)
    code = _wait_error_code(chain)
    if code in {"UNAVAILABLE", "DEADLINE_EXCEEDED"}:
        return True
    messages = [_rpc_error_message(item) for item in chain]
    if code is not None and any(marker in message for message in messages for marker in _WAIT_CONNECTION_MARKERS):
        return True
    if code == "INVALID_ARGUMENT":
        # A stream cut by GOAWAY can surface as an incomplete-envelope protocol error.
        if not any("protocol error" in message for message in messages):
            return False
    elif code not in {"INTERNAL", "ABORTED", "UNKNOWN", "CANCELLED"}:
        return False
    for depth, item in enumerate(chain):
        if depth and (isinstance(item, TimeoutError) or _rpc_code_name(item) == "DEADLINE_EXCEEDED"):
            return True
        if any(marker in messages[depth] for marker in _WAIT_TRANSPORT_MARKERS):
            return True
    return False


def _is_retryable_wait_poll_error(err: Exception) -> bool:
    if isinstance(err, SessionNotFoundError):
        return True
    return _wait_error_code(_wait_error_chain(err)) == "NOT_FOUND" or _is_transient_wait_error(err)


def _is_retryable_wait_stream_error(err: Exception) -> bool:
    if isinstance(err, _WaitStreamEndedError):
        return True
    return _wait_error_code(_wait_error_chain(err)) == "UNIMPLEMENTED" or _is_transient_wait_error(err)


# Caps one GetSession so a stalled connection cannot consume the whole readiness budget.
_WAIT_POLL_ATTEMPT_TIMEOUT = 10.0


def _wait_poll_call_kwargs(rpc, deadline: float) -> dict[str, float]:
    # An injected Client(rpc=...) keeps the get_session(request) contract; only built-in transports take a deadline.
    if not getattr(rpc, "_accepts_call_timeout", False):
        return {}
    limits = [_WAIT_POLL_ATTEMPT_TIMEOUT, deadline - time.monotonic()]
    unary_timeout = getattr(rpc, "_timeout", None)
    if unary_timeout:
        limits.append(unary_timeout)
    return {"timeout": max(0.001, min(limits))}


def _raise_mapped(err: Exception) -> None:
    mapped = map_rpc_error(err)
    if mapped is err:
        raise err
    raise mapped from err


def _resume_failed_error(sandbox_id: str, info: SandboxInfo) -> ResumeFailedError:
    suffix = f": {info.last_resume_error}" if info.last_resume_error else ""
    return ResumeFailedError(
        f"resume failed: sandbox {sandbox_id} reverted to {info.state}{suffix}"
    )


def _wait_ready_timeout(sandbox_id: str, last_err: Exception | None) -> TimeoutError:
    message = f"timeout waiting for sandbox {sandbox_id}"
    if last_err is None:
        return TimeoutError(message)
    timeout_err = TimeoutError(f"{message} (last error: {last_err})")
    timeout_err.__cause__ = last_err
    return timeout_err


# Resume retries Unavailable (paused source still tearing down) within this budget.
_RESUME_RETRY_BUDGET = 60.0
_RESUME_RETRY_INITIAL_DELAY = 1.0
_RESUME_RETRY_MAX_DELAY = 5.0
