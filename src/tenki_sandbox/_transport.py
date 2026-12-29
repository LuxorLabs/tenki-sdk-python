from __future__ import annotations

import os
from dataclasses import dataclass, field
from typing import Any
from urllib.parse import urlparse

from ._client_metadata import CLIENT_METADATA
from .constants import (
    API_KEY_PREFIXES,
    AUTH_TOKEN_ENVS,
    BASE_URL_ENVS,
    DEFAULT_BASE_URL,
    ENV_LUXOR_API_KEY,
    GATEWAY_URL_ENVS,
    SDK_USER_AGENT,
)
from .errors import InvalidAuthTokenError, MissingAuthTokenError, map_rpc_error


def read_env(names: tuple[str, ...]) -> str:
    """Returns the first usable environment value among names, trimmed, in order."""
    for name in names:
        value = (os.getenv(name) or "").strip()
        # LUXOR_API_KEY is also the Luxor Mining Pool key name, so other values count as unset.
        if name == ENV_LUXOR_API_KEY and not value.startswith(API_KEY_PREFIXES):
            continue
        if value:
            return value
    return ""


def _validate_auth_token(auth_token: str) -> str:
    token = auth_token.strip()
    if not token:
        raise MissingAuthTokenError()
    if not token.startswith(API_KEY_PREFIXES):
        raise InvalidAuthTokenError()
    return token


class _AuthToken(str):
    def __repr__(self) -> str:
        return "'[REDACTED]'"


def resolve_auth_token(auth_token: str | None, api_key: str | None = None) -> str:
    # Strip first so a whitespace-only value counts as absent; auth_token wins over its alias.
    explicit = (auth_token or "").strip()
    alias = (api_key or "").strip()
    token = explicit or alias or read_env(AUTH_TOKEN_ENVS)
    return _AuthToken(_validate_auth_token(token or ""))


def resolve_base_url(base_url: str | None) -> str:
    return (
        base_url
        or read_env(BASE_URL_ENVS)
        or DEFAULT_BASE_URL
    ).strip()


def _parse_url(url: str):
    normalized = url.strip()
    if "://" not in normalized:
        normalized = "https://" + normalized
    return urlparse(normalized)


def resolve_gateway_url(gateway_url: str | None, base_url: str) -> str:
    explicit = (gateway_url or read_env(GATEWAY_URL_ENVS)).strip()
    if explicit:
        return explicit
    parsed = _parse_url(base_url)
    host = parsed.hostname or parsed.netloc or parsed.path
    port = parsed.port
    if parsed.hostname is None:
        host = host.split("/", 1)[0]
        if ":" in host:
            maybe_host, maybe_port = host.rsplit(":", 1)
            if maybe_port.isdigit():
                host = maybe_host
                port = int(maybe_port)
    if host.startswith("api."):
        host = "sandbox-gateway." + host.removeprefix("api.")
    elif host.startswith("app."):
        host = "sandbox-gateway." + host.removeprefix("app.")
    else:
        host = "sandbox-gateway." + host
    if port is not None:
        host = f"{host}:{port}"
    scheme = "wss" if parsed.scheme != "http" else "ws"
    return f"{scheme}://{host}"


# Matches the Go SDK's HTTP/2 ReadIdleTimeout/PingTimeout so a dead connection fails within ~35s.
KEEPALIVE_CHANNEL_OPTIONS = (
    ("grpc.keepalive_time_ms", 30_000),
    ("grpc.keepalive_timeout_ms", 5_000),
    # grpc-core waits for the PING ack on its own timer, 60s by default.
    ("grpc.http2.ping_timeout_ms", 5_000),
    ("grpc.http2.max_pings_without_data", 0),
)

# grpc-core prepends the primary user agent to its own, like the Go and TypeScript SDKs.
SDK_CHANNEL_OPTIONS = (("grpc.primary_user_agent", SDK_USER_AGENT),)
# A unary ReadFile returns up to 32 MiB plus its envelope; grpc-core otherwise refuses replies above 4 MiB.
MAX_RECEIVE_CHANNEL_OPTIONS = (("grpc.max_receive_message_length", 33 << 20),)
CHANNEL_OPTIONS = KEEPALIVE_CHANNEL_OPTIONS + SDK_CHANNEL_OPTIONS + MAX_RECEIVE_CHANNEL_OPTIONS


def grpc_target(base_url: str) -> tuple[str, bool]:
    parsed = _parse_url(base_url)
    secure = parsed.scheme != "http"
    target = parsed.hostname or parsed.netloc or parsed.path
    if target and parsed.port is not None:
        target = f"{target}:{parsed.port}"
    elif target and ":" not in target:
        target = f"{target}:{443 if secure else 80}"
    return target, secure


def http_base_url(base_url: str) -> str:
    parsed = _parse_url(base_url)
    scheme = "http" if parsed.scheme == "http" else "https"
    host = parsed.hostname or parsed.netloc or parsed.path
    if parsed.port is not None:
        host = f"{host}:{parsed.port}"
    return f"{scheme}://{host}"


class _RouteNotFoundError(Exception):
    """The HTTP path itself is not mounted (plain 404, non-Connect body)."""


class _ConnectError(Exception):
    """Connect-protocol error shaped like a grpc.RpcError for map_rpc_error."""

    class _Code:
        def __init__(self, name: str) -> None:
            self.name = name

    def __init__(self, code: str, message: str) -> None:
        super().__init__(message or code)
        self._code = self._Code((code or "unknown").upper())
        self._message = message or code

    def code(self) -> "_ConnectError._Code":
        return self._code

    def details(self) -> str:
        return self._message


def auth_metadata(auth_token: str) -> tuple[tuple[str, str], ...]:
    token = _validate_auth_token(auth_token)
    return (("authorization", f"Bearer {token}"),) + CLIENT_METADATA


@dataclass
class GrpcConfig:
    base_url: str
    auth_token: str = field(repr=False)
    timeout: float | None = None
    channel_options: tuple[tuple[str, int | str], ...] = ()


# Server-/bidi-streaming RPCs (return an iterator sync / async iterator aio).
# They are open-ended — long-lived (run, dial, host_port_tunnel) or
# caller-bounded (wait_session passes its own timeout) — so the client-wide
# unary timeout must NOT be applied as their deadline, or a persistent stream
# dies with DEADLINE_EXCEEDED. Shared with the aio transport.
_STREAMING_OUT = frozenset({"wait_session", "run", "read_file_stream", "dial", "host_port_tunnel"})


class GrpcSandboxRPC:
    _accepts_call_timeout = True
    _methods = {
        "create_session": "CreateSession",
        "create_session_with_injection_credentials": "CreateSessionWithInjectionCredentials",
        "set_session_injection_credential": "SetSessionInjectionCredential",
        "revoke_session_injection_credential": "RevokeSessionInjectionCredential",
        "create_session_with_public_egress": "CreateSessionWithPublicEgress",
        "create_session_credential": "CreateSessionCredential",
        "get_session": "GetSession",
        "get_session_metrics": "GetSessionMetrics",
        "get_session_cost": "GetSessionCost",
        "batch_get_session_costs": "BatchGetSessionCosts",
        "wait_session": "WaitSession",
        "list_workspace_sandboxes": "ListWorkspaceSandboxes",
        "update_session": "UpdateSession",
        "terminate_session": "TerminateSession",
        "extend_session": "ExtendSession",
        "pause_session": "PauseSession",
        "resume_session": "ResumeSession",
        "run": "Run",
        "write_file": "WriteFile",
        "read_file": "ReadFile",
        "read_file_stream": "ReadFileStream",
        "write_file_stream": "WriteFileStream",
        "stat": "Stat",
        "mkdir": "Mkdir",
        "remove": "Remove",
        "list": "List",
        "git_operation": "GitOperation",
        "expose_port": "ExposePort",
        "unexpose_port": "UnexposePort",
        "list_exposed_ports": "ListExposedPorts",
        "create_preview_url": "CreatePreviewUrl",
        "delete_preview_url": "DeletePreviewUrl",
        "bind_preview_url": "BindPreviewUrl",
        "unbind_preview_url": "UnbindPreviewUrl",
        "list_preview_urls": "ListPreviewUrls",
        "get_preview_url": "GetPreviewUrl",
        "create_volume": "CreateVolume",
        "get_volume": "GetVolume",
        "list_volumes": "ListVolumes",
        "update_volume": "UpdateVolume",
        "delete_volume": "DeleteVolume",
        "create_egress_policy": "CreateEgressPolicy",
        "create_egress_policy_with_public_egress": "CreateEgressPolicyWithPublicEgress",
        "update_egress_policy": "UpdateEgressPolicy",
        "update_egress_policy_with_public_egress": "UpdateEgressPolicyWithPublicEgress",
        "get_egress_policy": "GetEgressPolicy",
        "list_egress_policies": "ListEgressPolicies",
        "delete_egress_policy": "DeleteEgressPolicy",
        "resize_volume": "ResizeVolume",
        "attach_volume": "AttachVolume",
        "detach_volume": "DetachVolume",
        "create_registry_credential": "CreateRegistryCredential",
        "get_registry_credential": "GetRegistryCredential",
        "list_registry_credentials": "ListRegistryCredentials",
        "update_registry_credential": "UpdateRegistryCredential",
        "delete_registry_credential": "DeleteRegistryCredential",
        "test_registry_credential": "TestRegistryCredential",
        "create_storage_connection": "CreateStorageConnection",
        "list_storage_connections": "ListStorageConnections",
        "update_storage_connection": "UpdateStorageConnection",
        "delete_storage_connection": "DeleteStorageConnection",
        "list_storage_mounts": "ListStorageMounts",
        "attach_storage_mount": "AttachStorageMount",
        "detach_storage_mount": "DetachStorageMount",
        "test_storage_connection": "TestStorageConnection",
        "get_storage_defaults": "GetStorageDefaults",
        "get_base_image_defaults": "GetBaseImageDefaults",
        "save_storage_defaults": "SaveStorageDefaults",
        "create_snapshot": "CreateSnapshot",
        "fork_session": "ForkSession",
        "get_snapshot": "GetSnapshot",
        "get_snapshot_download_url": "GetSnapshotDownloadURL",
        "update_ssh_authorized_keys": "UpdateSSHAuthorizedKeys",
        "refresh_session_secrets": "RefreshSessionSecrets",
        "list_session_snapshots": "ListSessionSnapshots",
        "list_workspace_snapshots": "ListWorkspaceSnapshots",
        "list_dangling_snapshots": "ListDanglingSnapshots",
        "delete_snapshot": "DeleteSnapshot",
        "update_snapshot": "UpdateSnapshot",
        "create_template": "CreateTemplate",
        "get_template": "GetTemplate",
        "list_templates": "ListTemplates",
        "update_template": "UpdateTemplate",
        "delete_template": "DeleteTemplate",
        "build_template": "BuildTemplate",
        "get_template_build": "GetTemplateBuild",
        "list_active_template_builds": "ListActiveTemplateBuilds",
        "cancel_template_build": "CancelTemplateBuild",
        "get_template_context": "GetTemplateContext",
        "begin_template_context_upload": "BeginTemplateContextUpload",
        "upload_template_context_part": "UploadTemplateContextPart",
        "complete_template_context_upload": "CompleteTemplateContextUpload",
        "who_am_i": "WhoAmI",
        "list_ci_runner_sizes": "ListCIRunnerSizes",
        "get_workspace_sandbox_usage": "GetWorkspaceSandboxUsage",
        "publish_registry_image": "PublishRegistryImage",
        "set_registry_image_visibility": "SetRegistryImageVisibility",
        "delete_registry_image": "DeleteRegistryImage",
        "delete_registry_image_version": "DeleteRegistryImageVersion",
        "list_registry_images": "ListRegistryImages",
        "get_registry_image": "GetRegistryImage",
        "resolve_registry_ref": "ResolveRegistryRef",
        "share_image": "ShareImage",
        "revoke_registry_share_grant": "RevokeRegistryShareGrant",
        "list_registry_share_grants": "ListRegistryShareGrants",
        "unshare_registry_image": "UnshareRegistryImage",
        "dial": "Dial",
        "host_port_tunnel": "HostPortTunnel",
    }

    _ssh_methods = {
        "issue_ssh_cert": "IssueSandboxSSHCert",
        "list_active_ssh_gateways": "ListActiveSSHGateways",
    }

    _SSH_SERVICE = "tenki.sandbox.v1.SSHGatewayClientService"
    # Engines predating the client-service split (#3866) serve the same two
    # RPCs (same request/response messages) on the legacy combined service.
    _SSH_LEGACY_SERVICE = "tenki.sandbox.v1.SSHGatewayService"

    def __init__(self, config: GrpcConfig) -> None:
        import grpc

        from tenki_sandbox._internal.proto.tenki.sandbox.v1 import sandbox_pb2_grpc

        target, secure = grpc_target(config.base_url)
        if not target:
            target = config.base_url
        if not secure:
            self._channel = grpc.insecure_channel(target, options=config.channel_options)
        else:
            self._channel = grpc.secure_channel(
                target, grpc.ssl_channel_credentials(), options=config.channel_options
            )
        self._stub = sandbox_pb2_grpc.SandboxServiceStub(self._channel)
        self._http_base = http_base_url(config.base_url)
        self._metadata = auth_metadata(config.auth_token)
        self._timeout = config.timeout

    def close(self) -> None:
        close = getattr(self._channel, "close", None)
        if callable(close):
            close()

    def __getattr__(self, name: str) -> Any:
        rpc_name = self._methods.get(name)
        if rpc_name is not None:
            method = getattr(object.__getattribute__(self, "_stub"), rpc_name)

            default_timeout = None if name in _STREAMING_OUT else self._timeout

            def call(request, *args, **kwargs):
                timeout = kwargs.pop("timeout", default_timeout)
                progress = kwargs.pop("_upload_progress", None)
                try:
                    if progress is not None:
                        return progress.wait(method.future(
                            request, *args, metadata=self._metadata, timeout=timeout, **kwargs
                        ))
                    return method(
                        request,
                        *args,
                        metadata=self._metadata,
                        timeout=timeout,
                        **kwargs,
                    )
                except Exception as err:
                    raise map_rpc_error(err) from err

            call._accepts_upload_progress = True
            return call

        rpc_name = self._ssh_methods.get(name)
        if rpc_name is None:
            raise AttributeError(name)

        def ssh_call(request, *args, **kwargs):
            timeout = kwargs.pop("timeout", self._timeout)
            try:
                return self._connect_unary(
                    self._SSH_SERVICE, rpc_name, request, timeout=timeout
                )
            except _RouteNotFoundError:
                pass
            try:
                return self._connect_unary(
                    self._SSH_LEGACY_SERVICE, rpc_name, request, timeout=timeout
                )
            except _RouteNotFoundError as err:
                raise map_rpc_error(
                    _ConnectError(
                        "unimplemented", f"{rpc_name}: not served by this engine"
                    )
                ) from err

        return ssh_call

    def _connect_unary(
        self, service: str, rpc_name: str, request, *, timeout: float | None = None
    ):
        return connect_unary_blocking(
            self._http_base, self._metadata, service, rpc_name, request, timeout=timeout
        )


def connect_unary_blocking(
    http_base: str,
    metadata: tuple[tuple[str, str], ...],
    service: str,
    rpc_name: str,
    request,
    *,
    timeout: float | None = None,
):
    # SSHGatewayClientService is called via the Connect protocol (a plain
    # HTTPS POST with a binary proto body), matching the Go SDK. Edge
    # ingress does not route the raw-gRPC protocol for this service.
    #
    # Blocking (urllib) by design: the async client reuses this via
    # loop.run_in_executor since these two RPCs are rare and not hot-path.
    import json
    import urllib.error
    import urllib.request

    from tenki_sandbox._internal.proto.tenki.sandbox.v1 import (
        ssh_gateway_client_pb2,
    )

    response_types = {
        "IssueSandboxSSHCert": ssh_gateway_client_pb2.IssueSandboxSSHCertResponse,
        "ListActiveSSHGateways": ssh_gateway_client_pb2.ListActiveSSHGatewaysResponse,
    }
    response_cls = response_types[rpc_name]

    req = urllib.request.Request(
        f"{http_base}/{service}/{rpc_name}",
        data=request.SerializeToString(),
        method="POST",
    )
    req.add_header("Content-Type", "application/proto")
    req.add_header("Connect-Protocol-Version", "1")
    req.add_header("User-Agent", SDK_USER_AGENT)
    for key, value in metadata:
        req.add_header(key, value)
    try:
        with urllib.request.urlopen(req, timeout=timeout or 30) as resp:
            body = resp.read()
    except urllib.error.HTTPError as err:
        code, message = "", ""
        try:
            payload = json.loads(err.read().decode("utf-8", errors="replace"))
            code = payload.get("code", "")
            message = payload.get("message", "")
        except Exception:
            pass
        if not code:
            if err.code == 404:
                raise _RouteNotFoundError(f"{service}/{rpc_name}") from err
            code = "unknown"
        if not message:
            message = f"HTTP {err.code}"
        raise map_rpc_error(_ConnectError(code, message)) from err
    except Exception as err:
        raise map_rpc_error(err) from err
    response = response_cls()
    response.ParseFromString(body)
    return response
