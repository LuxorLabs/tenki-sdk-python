from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime
from typing import Literal

import grpc

from ._internal.proto.tenki.cloud.workspace.v1beta1 import secrets_pb2 as secrets_pb
from ._internal.proto.tenki.cloud.workspace.v1beta1 import secrets_pb2_grpc
from ._internal.proto.tenki.cloud.workspace.v1beta1 import variables_pb2 as pb
from ._internal.proto.tenki.cloud.workspace.v1beta1 import variables_pb2_grpc
from .workspace_secrets import (
    SecretRepositoryPage,
    _environment,
    _repository,
    _repository_page,
    _time,
)


class WorkspaceVariableError(Exception):
    """A failed variable RPC; str() is the server's message and code its gRPC status."""

    def __init__(self, message: str, code: grpc.StatusCode):
        super().__init__(message)
        self.code = code


# Where a variable applies: every CI job and sandbox in the workspace, or CI jobs in one repository.
VariableAvailability = Literal["workspace", "repository"]


@dataclass(frozen=True)
class WorkspaceVariable:
    id: str
    workspace_id: str
    name: str
    value: str
    # Repository (owner/name) whose CI jobs get the variable; None for a workspace variable.
    repository: str | None = None
    # One-line note for the people who manage the variable; empty when there is none.
    description: str = ""
    created_at: datetime | None = None
    updated_at: datetime | None = None
    environment: str | None = None


@dataclass(frozen=True)
class VariablePage:
    variables: list[WorkspaceVariable]
    next_cursor: str


def _variable(variable) -> WorkspaceVariable:
    return WorkspaceVariable(
        id=variable.id,
        workspace_id=variable.workspace_id,
        name=variable.name,
        value=variable.value,
        repository=variable.repository or None,
        environment=variable.environment or None,
        description=variable.description,
        created_at=_time(variable, "created_at"),
        updated_at=_time(variable, "updated_at"),
    )


def _page(response) -> VariablePage:
    return VariablePage(
        [_variable(variable) for variable in response.variables], response.next_cursor
    )


def _availability(availability: VariableAvailability | None, repository: str | None) -> int:
    # As for secrets: a repository alone means repository availability, and workspace refuses one.
    if repository:
        if availability == "workspace":
            raise ValueError("availability 'workspace' cannot be combined with a repository")
        _repository(repository)
    if availability is None:
        return (
            pb.VARIABLE_AVAILABILITY_REPOSITORY
            if repository
            else pb.VARIABLE_AVAILABILITY_UNSPECIFIED
        )
    if availability not in ("workspace", "repository"):
        raise ValueError(f"availability must be 'workspace' or 'repository', got {availability!r}")
    return pb.VariableAvailability.Value(f"VARIABLE_AVAILABILITY_{availability.upper()}")


def _value(value: str) -> str:
    if not isinstance(value, str):
        raise TypeError("Variable value must be str")
    # protobuf would raise UnicodeEncodeError for a lone surrogate, carrying the whole value.
    if any(0xD800 <= ord(c) <= 0xDFFF for c in value):
        raise ValueError("variable value must be valid UTF-8")
    return value


def _create_request(
    workspace_id: str,
    name: str,
    value: str,
    repository: str | None,
    description: str | None,
    environment: str | None,
):
    return pb.CreateVariableRequest(
        workspace_id=workspace_id,
        name=name,
        value=_value(value),
        repository=_repository(repository) if repository else "",
        description=description or "",
        environment=_environment(environment, repository),
    )


def _update_request(
    workspace_id: str,
    variable_id: str,
    value: str | None,
    description: str | None,
    availability: VariableAvailability | None,
    repository: str | None,
):
    request = pb.UpdateVariableRequest(
        workspace_id=workspace_id,
        variable_id=variable_id,
        availability=_availability(availability, repository),
        repository=_repository(repository) if availability == "repository" else repository or "",
    )
    if value is not None:
        request.value = _value(value)
    if description is not None:
        request.description = description
    return request


def _list_request(
    workspace_id: str,
    page_size: int,
    cursor: str,
    availability: VariableAvailability | None,
    repository: str | None,
    environment: str | None,
):
    return pb.ListVariablesRequest(
        workspace_id=workspace_id,
        page_size=page_size,
        cursor=cursor,
        availability=_availability(availability, repository),
        repository=repository or "",
        environment=_environment(environment, repository),
    )


class _VariablesBase:
    def __init__(self, channel_factory, metadata, timeout: float, workspace_id: str):
        self._channel_factory = channel_factory
        self._metadata = metadata
        self._timeout = timeout
        self._workspace_id = workspace_id

    @property
    def _stub(self):
        return variables_pb2_grpc.WorkspaceVariablesServiceStub(self._channel_factory())

    @property
    def _secrets_stub(self):
        return secrets_pb2_grpc.WorkspaceSecretsServiceStub(self._channel_factory())


class _Variables(_VariablesBase):
    """Workspace variable management. Values are plain text and come back with every variable a method returns."""

    def _call(self, rpc, request):
        try:
            return rpc(request, metadata=self._metadata, timeout=self._timeout)
        except grpc.RpcError as err:
            raise WorkspaceVariableError(err.details(), err.code()) from err

    def create(
        self,
        name: str,
        value: str,
        *,
        repository: str | None = None,
        environment: str | None = None,
        description: str | None = None,
    ) -> WorkspaceVariable:
        """With ``repository`` (owner/name, connected to the workspace), only CI jobs there get it,
        in place of a workspace variable of the same name. ``environment`` requires
        ``repository`` and limits access to jobs approved for that CI environment."""
        request = _create_request(
            self._workspace_id, name, value, repository, description, environment
        )
        response = self._call(self._stub.CreateVariable, request)
        return _variable(response.variable)

    def update(
        self,
        variable_id: str,
        *,
        value: str | None = None,
        description: str | None = None,
        availability: VariableAvailability | None = None,
        repository: str | None = None,
    ) -> WorkspaceVariable:
        """Change what is set: value="" sets an empty value and description="" clears it;
        availability="repository", or repository alone, moves the variable to repository."""
        request = _update_request(
            self._workspace_id, variable_id, value, description, availability, repository
        )
        response = self._call(self._stub.UpdateVariable, request)
        return _variable(response.variable)

    def get(self, variable_id: str) -> WorkspaceVariable:
        request = pb.GetVariableRequest(workspace_id=self._workspace_id, variable_id=variable_id)
        response = self._call(self._stub.GetVariable, request)
        return _variable(response.variable)

    def delete(self, variable_id: str) -> WorkspaceVariable:
        """Delete the variable for good and return it as it was."""
        request = pb.DeleteVariableRequest(workspace_id=self._workspace_id, variable_id=variable_id)
        response = self._call(self._stub.DeleteVariable, request)
        return _variable(response.variable)

    def list(
        self,
        *,
        page_size: int = 0,
        cursor: str = "",
        availability: VariableAvailability | None = None,
        repository: str | None = None,
        environment: str | None = None,
    ) -> VariablePage:
        """availability filters the list; repository, with or without availability="repository",
        narrows it to one repository. ``environment`` filters within that repository."""
        request = _list_request(
            self._workspace_id, page_size, cursor, availability, repository, environment
        )
        response = self._call(self._stub.ListVariables, request)
        return _page(response)

    def list_repositories(
        self, *, page_size: int = 0, cursor: str = "", search: str = ""
    ) -> SecretRepositoryPage:
        """Lists the connected repositories a variable can be limited to."""
        request = secrets_pb.ListSecretRepositoriesRequest(
            workspace_id=self._workspace_id, page_size=page_size, cursor=cursor, search=search
        )
        response = self._call(self._secrets_stub.ListSecretRepositories, request)
        return _repository_page(response)


class _AsyncVariables(_VariablesBase):
    """Workspace variable management. Values are plain text and come back with every variable a method returns."""

    async def _call(self, rpc, request):
        try:
            return await rpc(request, metadata=self._metadata, timeout=self._timeout)
        except grpc.RpcError as err:
            raise WorkspaceVariableError(err.details(), err.code()) from err

    async def create(
        self,
        name: str,
        value: str,
        *,
        repository: str | None = None,
        environment: str | None = None,
        description: str | None = None,
    ) -> WorkspaceVariable:
        """With ``repository`` (owner/name, connected to the workspace), only CI jobs there get it,
        in place of a workspace variable of the same name. ``environment`` requires
        ``repository`` and limits access to jobs approved for that CI environment."""
        request = _create_request(
            self._workspace_id, name, value, repository, description, environment
        )
        response = await self._call(self._stub.CreateVariable, request)
        return _variable(response.variable)

    async def update(
        self,
        variable_id: str,
        *,
        value: str | None = None,
        description: str | None = None,
        availability: VariableAvailability | None = None,
        repository: str | None = None,
    ) -> WorkspaceVariable:
        """Change what is set: value="" sets an empty value and description="" clears it;
        availability="repository", or repository alone, moves the variable to repository."""
        request = _update_request(
            self._workspace_id, variable_id, value, description, availability, repository
        )
        response = await self._call(self._stub.UpdateVariable, request)
        return _variable(response.variable)

    async def get(self, variable_id: str) -> WorkspaceVariable:
        request = pb.GetVariableRequest(workspace_id=self._workspace_id, variable_id=variable_id)
        response = await self._call(self._stub.GetVariable, request)
        return _variable(response.variable)

    async def delete(self, variable_id: str) -> WorkspaceVariable:
        """Delete the variable for good and return it as it was."""
        request = pb.DeleteVariableRequest(workspace_id=self._workspace_id, variable_id=variable_id)
        response = await self._call(self._stub.DeleteVariable, request)
        return _variable(response.variable)

    async def list(
        self,
        *,
        page_size: int = 0,
        cursor: str = "",
        availability: VariableAvailability | None = None,
        repository: str | None = None,
        environment: str | None = None,
    ) -> VariablePage:
        """availability filters the list; repository, with or without availability="repository",
        narrows it to one repository. ``environment`` filters within that repository."""
        request = _list_request(
            self._workspace_id, page_size, cursor, availability, repository, environment
        )
        response = await self._call(self._stub.ListVariables, request)
        return _page(response)

    async def list_repositories(
        self, *, page_size: int = 0, cursor: str = "", search: str = ""
    ) -> SecretRepositoryPage:
        """Lists the connected repositories a variable can be limited to."""
        request = secrets_pb.ListSecretRepositoriesRequest(
            workspace_id=self._workspace_id, page_size=page_size, cursor=cursor, search=search
        )
        response = await self._call(self._secrets_stub.ListSecretRepositories, request)
        return _repository_page(response)
