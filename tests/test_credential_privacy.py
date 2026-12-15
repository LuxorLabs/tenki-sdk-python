from __future__ import annotations

import asyncio
import json
import pprint

import pytest
from _parity import PARITY_VECTORS
from hypothesis import given
from hypothesis import strategies as st

from tenki_sandbox import (
    AsyncClient,
    AsyncWorkspaceClient,
    Client,
    Sandbox,
    WorkspaceClient,
)
from tenki_sandbox._pb import pb
from tenki_sandbox._transport import GrpcConfig, resolve_gateway_url
from tenki_sandbox.aio.data_plane import AsyncDataPlaneCredentialManager
from tenki_sandbox.aio.sandbox import AsyncSandbox
from tenki_sandbox.data_plane import DataPlaneCredentialManager
from tenki_sandbox.models import SandboxInfo

AUTH_TOKEN = "tk_dummy-auth-token-private"
CREDENTIAL = "dummy-session-credential-private"


def rendered(*values: object) -> str:
    return "\n".join(f"{value!s} {value!r} {pprint.pformat(value)}" for value in values)


def test_sync_objects_redact_credentials():
    client = Client(auth_token=AUTH_TOKEN, base_url="http://127.0.0.1:1")
    workspace = WorkspaceClient(auth_token=AUTH_TOKEN, base_url="http://127.0.0.1:1")
    credential = pb.SessionCredential(credential=CREDENTIAL)
    sandbox = Sandbox(
        client,
        SandboxInfo(id="session-privacy", state="RUNNING"),
        data_plane_credential=credential,
    )
    manager = DataPlaneCredentialManager(sandbox, credential)
    try:
        assert ("authorization", f"Bearer {AUTH_TOKEN}") in workspace.secrets._metadata
        assert sandbox._data_plane_credentials.current() == CREDENTIAL
        output = rendered(
            client,
            workspace,
            workspace.secrets,
            vars(workspace),
            sandbox,
            manager,
            GrpcConfig(base_url="http://127.0.0.1:1", auth_token=AUTH_TOKEN),
        )
        assert AUTH_TOKEN not in output
        assert CREDENTIAL not in output
        assert "REDACTED" in repr(client)
        assert "session-privacy" in repr(sandbox)
    finally:
        manager.stop()
        workspace.close()
        client.close()


def test_async_objects_redact_credentials():
    async def scenario() -> str:
        client = AsyncClient(auth_token=AUTH_TOKEN, base_url="http://127.0.0.1:1")
        workspace = AsyncWorkspaceClient(
            auth_token=AUTH_TOKEN, base_url="http://127.0.0.1:1"
        )
        credential = pb.SessionCredential(credential=CREDENTIAL)
        sandbox = AsyncSandbox(
            client,
            SandboxInfo(id="session-privacy", state="RUNNING"),
            data_plane_credential=credential,
        )
        manager = AsyncDataPlaneCredentialManager(sandbox, credential)
        try:
            assert ("authorization", f"Bearer {AUTH_TOKEN}") in workspace.secrets._metadata
            assert manager.current() == CREDENTIAL
            return rendered(
                client, workspace, workspace.secrets, vars(workspace), sandbox, manager
            )
        finally:
            manager.stop()
            await workspace.close()
            await client.close()

    output = asyncio.run(scenario())
    assert AUTH_TOKEN not in output
    assert CREDENTIAL not in output
    assert "REDACTED" in output


@pytest.mark.parametrize("case", PARITY_VECTORS["gateways"])
def test_gateway_vectors(case):
    assert resolve_gateway_url(" ", case["url"]) == "wss://" + case["host"]


@given(
    st.from_regex(r"[a-z]{1,20}", fullmatch=True).filter(lambda label: label not in ("api", "app")),
    st.sampled_from(["api.", "app.", ""]),
)
def test_gateway_drops_credentials_and_path(label, prefix):
    url = f"https://user:private@{prefix}{label}.example:8443/x?q=x"
    assert resolve_gateway_url(" ", url) == f"wss://sandbox-gateway.{label}.example:8443"


@given(st.uuids())
async def test_client_hides_generated_credentials(sdk, token):
    secret = f"tk_{token}"
    client = sdk.client(auth_token=secret, base_url="http://127.0.0.1:1")
    try:
        assert client.auth_token == secret
        assert secret not in repr(client.auth_token)
        assert ("authorization", f"Bearer {secret}") in client._rpc._metadata
        assert secret not in rendered(client, vars(client))
        assert secret not in json.dumps(vars(client), default=str)
        assert secret not in json.dumps(client, default=str)
    finally:
        await sdk.call(client.close)
