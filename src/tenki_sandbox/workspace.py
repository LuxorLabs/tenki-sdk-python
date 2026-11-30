from __future__ import annotations

import grpc

from ._transport import (
    MAX_RECEIVE_CHANNEL_OPTIONS,
    SDK_CHANNEL_OPTIONS,
    auth_metadata,
    grpc_target,
    read_env,
    resolve_auth_token,
)
from .constants import CLOUD_API_URL_ENVS, DEFAULT_BASE_URL
from .workspace_secrets import _AsyncSecrets, _Secrets
from .workspace_variables import _AsyncVariables, _Variables


class _WorkspaceClientBase:
    _async = False

    def __init__(
        self,
        *,
        workspace_id: str = "",
        auth_token: str | None = None,
        api_key: str | None = None,
        base_url: str | None = None,
        timeout: float = 30,
        root_certificates: bytes | None = None,
    ):
        metadata = auth_metadata(resolve_auth_token(auth_token, api_key))
        endpoint = base_url or read_env(CLOUD_API_URL_ENVS) or DEFAULT_BASE_URL
        self._target, self._secure = grpc_target(endpoint)
        self._root_certificates = root_certificates
        self._channel = None
        self._closed = False
        if not self._async:
            self._ensure_channel()
        resource = _AsyncSecrets if self._async else _Secrets
        self.secrets = resource(self._ensure_channel, metadata, timeout, workspace_id)
        variables = _AsyncVariables if self._async else _Variables
        self.variables = variables(self._ensure_channel, metadata, timeout, workspace_id)

    def _ensure_channel(self):
        # Async channel creation must happen on the first RPC's event loop.
        if self._closed:
            raise RuntimeError("Workspace client is closed")
        if self._channel is None:
            api = grpc.aio if self._async else grpc
            # A page of variables can exceed gRPC's default 4 MiB.
            options = SDK_CHANNEL_OPTIONS + MAX_RECEIVE_CHANNEL_OPTIONS
            self._channel = (
                api.secure_channel(
                    self._target,
                    grpc.ssl_channel_credentials(self._root_certificates),
                    options=options,
                )
                if self._secure
                else api.insecure_channel(self._target, options=options)
            )
        return self._channel


class WorkspaceClient(_WorkspaceClientBase):
    """Owns workspace scope, authentication, and connection lifetime."""

    secrets: _Secrets
    variables: _Variables

    def close(self) -> None:
        self._closed = True
        if self._channel is not None:
            self._channel.close()

    def __enter__(self):
        return self

    def __exit__(self, *_):
        self.close()


class AsyncWorkspaceClient(_WorkspaceClientBase):
    """Async workspace client with the same resources as WorkspaceClient."""

    _async = True
    secrets: _AsyncSecrets
    variables: _AsyncVariables

    async def close(self) -> None:
        self._closed = True
        if self._channel is not None:
            await self._channel.close()

    async def __aenter__(self):
        return self

    async def __aexit__(self, *_):
        await self.close()
