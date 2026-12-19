from __future__ import annotations

import asyncio

import pytest

from tenki_sandbox import (
    AsyncClient,
    Client,
    RegistryAWSAccessKeyAuth,
    RegistryAWSRoleAuth,
    RegistryBasicAuth,
    RegistryCredentials,
    RegistryGCPServiceAccountAuth,
    TemplateSpec,
)
from tenki_sandbox._pb import registry_credential_pb as rc_pb
from tenki_sandbox.aio import AsyncRegistryCredentials
from tenki_sandbox.registry_credentials import _test, registry_credential

CREDENTIAL_ID = "0195f137-9a14-7a0b-b829-4e6ff55e2fc5"


def _credential(revision: int = 3) -> rc_pb.RegistryCredential:
    return rc_pb.RegistryCredential(
        id=CREDENTIAL_ID,
        workspace_id="ws-1",
        registry_host="ghcr.io",
        kind=rc_pb.REGISTRY_CREDENTIAL_KIND_BASIC,
        username="robot",
        revision=revision,
    )


class FakeRPC:
    def __init__(self) -> None:
        self.requests: list[tuple[str, object]] = []

    def _record(self, name, request):
        self.requests.append((name, request))

    def create_registry_credential(self, request):
        self._record("create", request)
        return rc_pb.CreateRegistryCredentialResponse(credential=_credential(1))

    def get_registry_credential(self, request):
        self._record("get", request)
        return rc_pb.GetRegistryCredentialResponse(credential=_credential(3))

    def list_registry_credentials(self, request):
        self._record("list", request)
        return rc_pb.ListRegistryCredentialsResponse(
            credentials=[_credential()], aws_principal_arn="arn:aws:iam::000000000000:role/luxor"
        )

    def update_registry_credential(self, request):
        self._record("update", request)
        return rc_pb.UpdateRegistryCredentialResponse(credential=_credential(request.expected_revision + 1))

    def delete_registry_credential(self, request):
        self._record("delete", request)
        return rc_pb.DeleteRegistryCredentialResponse()

    def test_registry_credential(self, request):
        self._record("test", request)
        return rc_pb.TestRegistryCredentialResponse(
            ok=False,
            reason=rc_pb.REGISTRY_CREDENTIAL_TEST_REASON_AUTH_FAILED,
            message="IMAGE_REGISTRY_AUTH_FAILED: rejected",
        )


class AsyncFakeRPC(FakeRPC):
    def __getattribute__(self, name):
        attr = super().__getattribute__(name)
        if name.endswith("_registry_credential") or name.endswith("_registry_credentials"):

            async def call(request):
                return attr(request)

            return call
        return attr


def test_client_exposes_registry_credentials():
    assert isinstance(Client(rpc=FakeRPC()).registry_credentials, RegistryCredentials)
    assert isinstance(AsyncClient(rpc=AsyncFakeRPC()).registry_credentials, AsyncRegistryCredentials)


def test_create_sends_each_kind_and_never_returns_the_secret():
    rpc = FakeRPC()
    credentials = RegistryCredentials(rpc)

    created = credentials.create(" ghcr.io ", RegistryBasicAuth("robot", "hunter2"))
    credentials.create("gcr.io", RegistryGCPServiceAccountAuth("{}"), workspace_id="ws-1")
    credentials.create("1.dkr.ecr.us-east-1.amazonaws.com", RegistryAWSAccessKeyAuth("AKIAEXAMPLEEXAMPLE", "aws-secret"))
    credentials.create("1.dkr.ecr.us-east-1.amazonaws.com", RegistryAWSRoleAuth("arn:aws:iam::111111111111:role/pull"))

    requests = [request for _, request in rpc.requests]
    assert requests[0].registry_host == "ghcr.io"
    assert requests[0].workspace_id == ""
    assert requests[0].auth.basic.password == "hunter2"
    assert requests[1].workspace_id == "ws-1"
    assert requests[1].auth.WhichOneof("auth") == "gcp_service_account"
    assert requests[2].auth.aws_access_key.secret_access_key == "aws-secret"
    assert requests[3].auth.aws_role.role_arn == "arn:aws:iam::111111111111:role/pull"
    assert created.kind == "BASIC"
    assert created.revision == 1
    assert "hunter2" not in repr(created)
    assert "hunter2" not in repr(RegistryBasicAuth("robot", "hunter2"))
    assert "aws-secret" not in repr(RegistryAWSAccessKeyAuth("AKIAEXAMPLEEXAMPLE", "aws-secret"))

    with pytest.raises(TypeError):
        credentials.create("ghcr.io", "hunter2")  # type: ignore[arg-type]


def test_update_and_delete_guard_the_revision():
    rpc = FakeRPC()
    credentials = RegistryCredentials(rpc)

    rotated = credentials.update(CREDENTIAL_ID, RegistryBasicAuth("robot", "rotated"))
    credentials.delete(rotated)
    credentials.delete(CREDENTIAL_ID, expected_revision=9)

    names = [name for name, _ in rpc.requests]
    assert names == ["get", "update", "delete", "delete"]
    assert rpc.requests[1][1].expected_revision == 3
    assert rotated.revision == 4
    assert rpc.requests[2][1].expected_revision == 4
    assert rpc.requests[3][1].expected_revision == 9


def test_list_and_test():
    rpc = FakeRPC()
    credentials = RegistryCredentials(rpc)

    listed = credentials.list()
    result = credentials.test(listed.credentials[0], " ghcr.io/acme/app ")

    assert listed.aws_principal_arn == "arn:aws:iam::000000000000:role/luxor"
    assert rpc.requests[-1][1].image == "ghcr.io/acme/app"
    assert rpc.requests[-1][1].credential_id == CREDENTIAL_ID
    assert not result.ok
    assert result.reason == "AUTH_FAILED"
    assert result.message.startswith("IMAGE_REGISTRY_AUTH_FAILED")


def test_async_matches_sync():
    rpc = AsyncFakeRPC()
    credentials = AsyncRegistryCredentials(rpc)

    async def run():
        await credentials.create("ghcr.io", RegistryBasicAuth("robot", "hunter2"))
        listed = await credentials.list()
        await credentials.update(CREDENTIAL_ID, RegistryBasicAuth("robot", "rotated"))
        await credentials.delete(listed.credentials[0])
        return await credentials.test(CREDENTIAL_ID, "ghcr.io/acme/app")

    result = asyncio.run(run())
    assert [name for name, _ in rpc.requests] == ["create", "list", "get", "update", "delete", "test"]
    assert rpc.requests[3][1].expected_revision == 3
    assert result.reason == "AUTH_FAILED"


def test_from_container_image_sets_the_credential():
    spec = TemplateSpec().from_container_image("ghcr.io/acme/app", credential=f" {CREDENTIAL_ID} ")
    assert spec.to_proto().base.container_image.credential_id == CREDENTIAL_ID
    spec = TemplateSpec().from_container_image("ghcr.io/acme/app", credential=_credential())
    assert spec.to_proto().base.container_image.credential_id == CREDENTIAL_ID
    assert TemplateSpec().from_container_image("ubuntu:24.04").to_proto().base.container_image.credential_id == ""


def test_unknown_registry_enums_are_forward_compatible():
    credential = _credential()
    credential.kind = 10001
    assert registry_credential(credential).kind == "UNKNOWN"
    assert _test(rc_pb.TestRegistryCredentialResponse(reason=10001)).reason == "UNKNOWN"
