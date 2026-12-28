import inspect
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone

import grpc
import pytest
from tenki import (
    AsyncWorkspaceClient,
    SecretRepositoryPage,
    VariablePage,
    WorkspaceClient,
    WorkspaceVariable,
    WorkspaceVariableError,
)
from tenki_sandbox._internal.proto.tenki.cloud.workspace.v1beta1 import (
    secrets_pb2,
    secrets_pb2_grpc,
    variables_pb2 as pb,
    variables_pb2_grpc,
)

CREATED_AT = datetime(2026, 11, 26, 8, tzinfo=timezone.utc)


class Server(
    variables_pb2_grpc.WorkspaceVariablesServiceServicer,
    secrets_pb2_grpc.WorkspaceSecretsServiceServicer,
):
    """Records requests and answers for one variable, like the engine."""

    def __init__(self):
        self.requests = []
        self.authorization = []
        self.failure = None

    def _record(self, request, context):
        self.requests.append(request)
        self.authorization.append(dict(context.invocation_metadata()).get("authorization"))
        if self.failure:
            context.abort(*self.failure)

    def CreateVariable(self, request, context):
        self._record(request, context)
        variable = pb.Variable(
            id="variable-1",
            workspace_id=request.workspace_id,
            name=request.name,
            value=request.value,
            repository=request.repository,
            environment=request.environment,
            description=request.description,
        )
        variable.created_at.FromDatetime(CREATED_AT)
        return pb.CreateVariableResponse(variable=variable)

    def UpdateVariable(self, request, context):
        self._record(request, context)
        return pb.UpdateVariableResponse(
            variable=pb.Variable(id=request.variable_id, name="API_URL", value=request.value)
        )

    def GetVariable(self, request, context):
        self._record(request, context)
        return pb.GetVariableResponse(
            variable=pb.Variable(id=request.variable_id, name="API_URL", value="a")
        )

    def DeleteVariable(self, request, context):
        self._record(request, context)
        return pb.DeleteVariableResponse(
            variable=pb.Variable(id=request.variable_id, name="API_URL", value="a")
        )

    def ListVariables(self, request, context):
        self._record(request, context)
        if request.page_size == 100:
            # The largest page: 100 variables of 64 KiB, beyond gRPC's default 4 MiB.
            full = [pb.Variable(id=f"variable-{i}", value="x" * (64 << 10)) for i in range(100)]
            return pb.ListVariablesResponse(variables=full)
        variable = pb.Variable(
            id="variable-1", name="API_URL", value="b", repository="acme/web", environment="staging"
        )
        return pb.ListVariablesResponse(variables=[variable], next_cursor="next")

    def ListSecretRepositories(self, request, context):
        self._record(request, context)
        return secrets_pb2.ListSecretRepositoriesResponse(
            repositories=[secrets_pb2.SecretRepository(full_name="acme/api")],
            next_cursor="acme/api",
        )


@pytest.fixture
def server():
    servicer = Server()
    grpc_server = grpc.server(ThreadPoolExecutor(max_workers=2))
    variables_pb2_grpc.add_WorkspaceVariablesServiceServicer_to_server(servicer, grpc_server)
    secrets_pb2_grpc.add_WorkspaceSecretsServiceServicer_to_server(servicer, grpc_server)
    servicer.url = f"http://127.0.0.1:{grpc_server.add_insecure_port('127.0.0.1:0')}"
    grpc_server.start()
    yield servicer
    grpc_server.stop(0).wait()


@pytest.fixture(params=[WorkspaceClient, AsyncWorkspaceClient])
async def client(request, server):
    client = request.param(workspace_id="workspace", auth_token="tk_test", base_url=server.url)
    yield client
    closed = client.close()
    if inspect.isawaitable(closed):
        await closed


async def call(client, method, *args, **kwargs):
    result = getattr(client.variables, method)(*args, **kwargs)
    return await result if inspect.isawaitable(result) else result


async def test_create_sends_scope_and_returns_value(client, server):
    scoped = await call(
        client,
        "create",
        "API_URL",
        "https://api.acme.dev",
        repository="acme/web",
        environment="staging",
        description="Staging API",
    )
    empty = await call(client, "create", "EMPTY", "")

    assert server.requests == [
        pb.CreateVariableRequest(
            workspace_id="workspace",
            name="API_URL",
            value="https://api.acme.dev",
            repository="acme/web",
            environment="staging",
            description="Staging API",
        ),
        pb.CreateVariableRequest(workspace_id="workspace", name="EMPTY"),
    ]
    assert server.authorization == ["Bearer tk_test", "Bearer tk_test"]
    assert scoped == WorkspaceVariable(
        id="variable-1",
        workspace_id="workspace",
        name="API_URL",
        value="https://api.acme.dev",
        repository="acme/web",
        environment="staging",
        description="Staging API",
        created_at=CREATED_AT,
    )
    assert (empty.value, empty.repository, empty.description) == ("", None, "")


async def test_update_sends_only_what_is_set(client, server):
    updated = await call(client, "update", "variable-1", value="")
    await call(client, "update", "variable-1", description="")
    await call(client, "update", "variable-1", repository="acme/web")
    await call(client, "update", "variable-1", availability="workspace")

    assert (updated.id, updated.value) == ("variable-1", "")
    assert server.requests == [
        pb.UpdateVariableRequest(workspace_id="workspace", variable_id="variable-1", value=""),
        pb.UpdateVariableRequest(
            workspace_id="workspace", variable_id="variable-1", description=""
        ),
        # A repository alone moves the variable there.
        pb.UpdateVariableRequest(
            workspace_id="workspace",
            variable_id="variable-1",
            availability=pb.VARIABLE_AVAILABILITY_REPOSITORY,
            repository="acme/web",
        ),
        pb.UpdateVariableRequest(
            workspace_id="workspace",
            variable_id="variable-1",
            availability=pb.VARIABLE_AVAILABILITY_WORKSPACE,
        ),
    ]
    assert server.requests[0].HasField("value") and not server.requests[0].HasField("description")
    assert server.requests[1].HasField("description") and not server.requests[1].HasField("value")


@pytest.mark.parametrize(
    "method, args, kwargs, error, match",
    [
        (
            "create",
            ("API_URL", "x"),
            {"environment": "staging"},
            ValueError,
            "requires a repository",
        ),
        ("create", ("API_URL", "x"), {"repository": "acme"}, ValueError, "owner/name"),
        (
            "update",
            ("variable-1",),
            {"availability": "workspace", "repository": "acme/web"},
            ValueError,
            "cannot be combined",
        ),
        ("update", ("variable-1",), {"availability": "repository"}, ValueError, "owner/name"),
        ("list", (), {"environment": "staging"}, ValueError, "requires a repository"),
        ("list", (), {"availability": "everywhere"}, ValueError, "availability"),
        ("create", ("API_URL", b"x"), {}, TypeError, "str"),
        ("update", ("variable-1",), {"value": b"x"}, TypeError, "str"),
        ("create", ("API_URL", "a" + chr(0xDC80)), {}, ValueError, "valid UTF-8"),
        ("update", ("variable-1",), {"value": "a" + chr(0xD800)}, ValueError, "valid UTF-8"),
    ],
)
async def test_refuses_malformed_scope_or_value_before_request(
    client, server, method, args, kwargs, error, match
):
    with pytest.raises(error, match=match) as raised:
        await call(client, method, *args, **kwargs)
    # A chained UnicodeEncodeError would carry the whole value.
    assert raised.value.__context__ is None
    assert server.requests == []


async def test_get_and_delete_by_id(client, server):
    got = await call(client, "get", "variable-1")
    removed = await call(client, "delete", "variable-2")

    assert (got.id, got.value) == ("variable-1", "a")
    assert (removed.id, removed.name) == ("variable-2", "API_URL")
    assert server.requests == [
        pb.GetVariableRequest(workspace_id="workspace", variable_id="variable-1"),
        pb.DeleteVariableRequest(workspace_id="workspace", variable_id="variable-2"),
    ]


async def test_list_and_repositories(client, server):
    page = await call(
        client, "list", page_size=2, cursor="current", repository="acme/web", environment="staging"
    )
    await call(client, "list", availability="workspace")
    repositories = await call(
        client, "list_repositories", page_size=1, cursor="acme/a", search="acme"
    )

    assert page == VariablePage(
        [
            WorkspaceVariable(
                id="variable-1",
                workspace_id="",
                name="API_URL",
                value="b",
                repository="acme/web",
                environment="staging",
            )
        ],
        "next",
    )
    assert repositories == SecretRepositoryPage(["acme/api"], "acme/api")
    assert server.requests == [
        pb.ListVariablesRequest(
            workspace_id="workspace",
            page_size=2,
            cursor="current",
            availability=pb.VARIABLE_AVAILABILITY_REPOSITORY,
            repository="acme/web",
            environment="staging",
        ),
        pb.ListVariablesRequest(
            workspace_id="workspace", availability=pb.VARIABLE_AVAILABILITY_WORKSPACE
        ),
        secrets_pb2.ListSecretRepositoriesRequest(
            workspace_id="workspace", page_size=1, cursor="acme/a", search="acme"
        ),
    ]


async def test_list_receives_a_full_page(client, server):
    page = await call(client, "list", page_size=100)

    assert len(page.variables) == 100
    assert all(len(v.value) == 64 << 10 for v in page.variables)


async def test_errors_keep_server_status(client, server):
    exists = "a variable with this name already exists in this workspace or repository"
    server.failure = (grpc.StatusCode.ALREADY_EXISTS, exists)

    with pytest.raises(WorkspaceVariableError) as raised:
        await call(client, "create", "api_url", "x")
    assert (raised.value.code, str(raised.value)) == (grpc.StatusCode.ALREADY_EXISTS, exists)
    with pytest.raises(WorkspaceVariableError):
        await call(client, "list_repositories")
