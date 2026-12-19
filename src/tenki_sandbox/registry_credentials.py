"""Workspace registry credentials that container image builds pull private images with.

Only workspace admins and API keys with Secrets access may change or test them. A secret is sent on create and
update only and is never returned.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import datetime
from typing import Any, Union

from ._pb import registry_credential_pb as rc_pb
from ._time import datetime_from_proto
from .errors import map_rpc_error


@dataclass(frozen=True)
class RegistryBasicAuth:
    """A username and password or access token: Docker Hub, GHCR, Azure ACR or a self-hosted registry."""

    username: str
    password: str = field(repr=False)


@dataclass(frozen=True)
class RegistryGCPServiceAccountAuth:
    """A Google Cloud service account key file (JSON) for Artifact Registry."""

    json_key: str = field(repr=False)


@dataclass(frozen=True)
class RegistryAWSAccessKeyAuth:
    """An AWS access key pair for ECR."""

    access_key_id: str
    secret_access_key: str = field(repr=False)


@dataclass(frozen=True)
class RegistryAWSRoleAuth:
    """An IAM role Luxor assumes with the workspace ID as external ID; nothing secret is stored."""

    role_arn: str


RegistryCredentialAuth = Union[RegistryBasicAuth, RegistryGCPServiceAccountAuth, RegistryAWSAccessKeyAuth, RegistryAWSRoleAuth]


@dataclass(frozen=True)
class RegistryCredential:
    id: str
    workspace_id: str
    registry_host: str
    """Normalized registry host, e.g. ghcr.io or index.docker.io."""
    kind: str
    """BASIC, GCP_SERVICE_ACCOUNT, AWS_ACCESS_KEY or AWS_ROLE."""
    username: str = ""
    """The basic username, the AWS access key ID or the service account email."""
    aws_role_arn: str = ""
    created_at: datetime | None = None
    updated_at: datetime | None = None
    last_used_at: datetime | None = None
    """When a template build last used the credential."""
    revision: int = 0


@dataclass(frozen=True)
class RegistryCredentialList:
    credentials: list[RegistryCredential]
    aws_principal_arn: str = ""
    """The principal an AWS_ROLE credential's trust policy must allow; empty when AWS roles are unavailable."""


@dataclass(frozen=True)
class RegistryCredentialTest:
    ok: bool
    reason: str
    """OK, AUTH_FAILED, IMAGE_NOT_FOUND, SECRET_MISSING, REGISTRY_UNAVAILABLE, ROLE_UNAVAILABLE or IMAGE_UNSUPPORTED."""
    message: str = ""
    """Why the test failed; empty when ok."""
    image_digest: str = ""
    """The image's linux/amd64 manifest digest when ok."""


def _auth_proto(auth: RegistryCredentialAuth) -> "rc_pb.RegistryCredentialAuth":
    if isinstance(auth, RegistryBasicAuth):
        return rc_pb.RegistryCredentialAuth(
            basic=rc_pb.RegistryBasicAuth(username=auth.username.strip(), password=auth.password)
        )
    if isinstance(auth, RegistryGCPServiceAccountAuth):
        return rc_pb.RegistryCredentialAuth(gcp_service_account=rc_pb.RegistryGCPServiceAccount(json_key=auth.json_key))
    if isinstance(auth, RegistryAWSAccessKeyAuth):
        return rc_pb.RegistryCredentialAuth(
            aws_access_key=rc_pb.RegistryAWSAccessKey(
                access_key_id=auth.access_key_id.strip(), secret_access_key=auth.secret_access_key
            )
        )
    if isinstance(auth, RegistryAWSRoleAuth):
        return rc_pb.RegistryCredentialAuth(aws_role=rc_pb.RegistryAWSRole(role_arn=auth.role_arn.strip()))
    raise TypeError(
        "auth must be RegistryBasicAuth, RegistryGCPServiceAccountAuth, RegistryAWSAccessKeyAuth or RegistryAWSRoleAuth"
    )


def _timestamp(proto, name: str) -> datetime | None:
    return datetime_from_proto(getattr(proto, name)) if proto.HasField(name) else None


def _enum_name(enum, value: int, prefix: str) -> str:
    try:
        return enum.Name(value).removeprefix(prefix)
    except ValueError:
        return "UNKNOWN"


def registry_credential(proto) -> RegistryCredential:
    return RegistryCredential(
        id=proto.id,
        workspace_id=proto.workspace_id,
        registry_host=proto.registry_host,
        kind=_enum_name(rc_pb.RegistryCredentialKind, proto.kind, "REGISTRY_CREDENTIAL_KIND_"),
        username=proto.username,
        aws_role_arn=proto.aws_role_arn,
        created_at=_timestamp(proto, "created_at"),
        updated_at=_timestamp(proto, "updated_at"),
        last_used_at=_timestamp(proto, "last_used_at"),
        revision=proto.revision,
    )


def _credential_id(credential: Any) -> str:
    candidate = credential if isinstance(credential, str) else getattr(credential, "id", None)
    if not isinstance(candidate, str) or not candidate.strip():
        raise ValueError("credential requires an id or a RegistryCredential")
    return candidate.strip()


def _known_revision(credential: Any, expected_revision: int | None) -> int | None:
    if expected_revision:
        return expected_revision
    return None if isinstance(credential, str) else getattr(credential, "revision", None) or None


def _create_request(registry_host: str, auth: RegistryCredentialAuth, workspace_id: str):
    return rc_pb.CreateRegistryCredentialRequest(
        workspace_id=(workspace_id or "").strip(), registry_host=registry_host.strip(), auth=_auth_proto(auth)
    )


def _list(response) -> RegistryCredentialList:
    return RegistryCredentialList(
        credentials=[registry_credential(item) for item in response.credentials],
        aws_principal_arn=response.aws_principal_arn,
    )


def _test(response) -> RegistryCredentialTest:
    return RegistryCredentialTest(
        ok=response.ok,
        reason=_enum_name(rc_pb.RegistryCredentialTestReason, response.reason, "REGISTRY_CREDENTIAL_TEST_REASON_"),
        message=response.message,
        image_digest=response.image_digest,
    )


class RegistryCredentials:
    def __init__(self, rpc) -> None:
        self._rpc = rpc

    def create(self, registry_host: str, auth: RegistryCredentialAuth, *, workspace_id: str = "") -> RegistryCredential:
        """Save a credential for a registry host such as ``ghcr.io``; ``workspace_id`` defaults to the API key's."""
        request = _create_request(registry_host, auth, workspace_id)
        try:
            return registry_credential(self._rpc.create_registry_credential(request).credential)
        except Exception as err:
            raise map_rpc_error(err) from err

    def get(self, credential_id: str) -> RegistryCredential:
        try:
            response = self._rpc.get_registry_credential(
                rc_pb.GetRegistryCredentialRequest(credential_id=credential_id.strip())
            )
            return registry_credential(response.credential)
        except Exception as err:
            raise map_rpc_error(err) from err

    def list(self, *, workspace_id: str = "") -> RegistryCredentialList:
        try:
            return _list(
                self._rpc.list_registry_credentials(
                    rc_pb.ListRegistryCredentialsRequest(workspace_id=(workspace_id or "").strip())
                )
            )
        except Exception as err:
            raise map_rpc_error(err) from err

    def update(
        self, credential: Any, auth: RegistryCredentialAuth, *, expected_revision: int | None = None
    ) -> RegistryCredential:
        """Replace the credential's secret (rotate it); a bare ID with no ``expected_revision`` updates the current revision."""
        credential_id, proto_auth = _credential_id(credential), _auth_proto(auth)
        revision = _known_revision(credential, expected_revision) or self.get(credential_id).revision
        try:
            response = self._rpc.update_registry_credential(
                rc_pb.UpdateRegistryCredentialRequest(
                    credential_id=credential_id, auth=proto_auth, expected_revision=revision
                )
            )
            return registry_credential(response.credential)
        except Exception as err:
            raise map_rpc_error(err) from err

    def delete(self, credential: Any, *, expected_revision: int | None = None) -> None:
        """Delete the credential and its secret; a bare ID with no ``expected_revision`` deletes the current revision."""
        credential_id = _credential_id(credential)
        revision = _known_revision(credential, expected_revision) or self.get(credential_id).revision
        try:
            self._rpc.delete_registry_credential(
                rc_pb.DeleteRegistryCredentialRequest(credential_id=credential_id, expected_revision=revision)
            )
        except Exception as err:
            raise map_rpc_error(err) from err

    def test(self, credential: Any, image: str) -> RegistryCredentialTest:
        """Read ``image``'s manifest with the credential, as a build would; a rejected credential is a result, not an error."""
        try:
            response = self._rpc.test_registry_credential(
                rc_pb.TestRegistryCredentialRequest(credential_id=_credential_id(credential), image=image.strip())
            )
            return _test(response)
        except Exception as err:
            raise map_rpc_error(err) from err


class AsyncRegistryCredentials:
    """Async counterpart of ``RegistryCredentials``."""

    def __init__(self, rpc) -> None:
        self._rpc = rpc

    async def create(
        self, registry_host: str, auth: RegistryCredentialAuth, *, workspace_id: str = ""
    ) -> RegistryCredential:
        request = _create_request(registry_host, auth, workspace_id)
        try:
            return registry_credential((await self._rpc.create_registry_credential(request)).credential)
        except Exception as err:
            raise map_rpc_error(err) from err

    async def get(self, credential_id: str) -> RegistryCredential:
        try:
            response = await self._rpc.get_registry_credential(
                rc_pb.GetRegistryCredentialRequest(credential_id=credential_id.strip())
            )
            return registry_credential(response.credential)
        except Exception as err:
            raise map_rpc_error(err) from err

    async def list(self, *, workspace_id: str = "") -> RegistryCredentialList:
        try:
            return _list(
                await self._rpc.list_registry_credentials(
                    rc_pb.ListRegistryCredentialsRequest(workspace_id=(workspace_id or "").strip())
                )
            )
        except Exception as err:
            raise map_rpc_error(err) from err

    async def update(
        self, credential: Any, auth: RegistryCredentialAuth, *, expected_revision: int | None = None
    ) -> RegistryCredential:
        credential_id, proto_auth = _credential_id(credential), _auth_proto(auth)
        revision = _known_revision(credential, expected_revision) or (await self.get(credential_id)).revision
        try:
            response = await self._rpc.update_registry_credential(
                rc_pb.UpdateRegistryCredentialRequest(
                    credential_id=credential_id, auth=proto_auth, expected_revision=revision
                )
            )
            return registry_credential(response.credential)
        except Exception as err:
            raise map_rpc_error(err) from err

    async def delete(self, credential: Any, *, expected_revision: int | None = None) -> None:
        credential_id = _credential_id(credential)
        revision = _known_revision(credential, expected_revision) or (await self.get(credential_id)).revision
        try:
            await self._rpc.delete_registry_credential(
                rc_pb.DeleteRegistryCredentialRequest(credential_id=credential_id, expected_revision=revision)
            )
        except Exception as err:
            raise map_rpc_error(err) from err

    async def test(self, credential: Any, image: str) -> RegistryCredentialTest:
        try:
            response = await self._rpc.test_registry_credential(
                rc_pb.TestRegistryCredentialRequest(credential_id=_credential_id(credential), image=image.strip())
            )
            return _test(response)
        except Exception as err:
            raise map_rpc_error(err) from err
