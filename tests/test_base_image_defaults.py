from __future__ import annotations

import pytest
from _fakes import FakeRPCError

from tenki_sandbox import (
    AsyncClient,
    BaseImageDefaults,
    Client,
    PermissionDeniedError,
    SandboxWarning,
    SandboxWarningCode,
    TemplateBaseImageDefaults,
)
from tenki_sandbox._pb import pb


class _BaseImageDefaultsRPC:
    def __init__(self, error: Exception | None = None):
        self.error = error
        self.requests: list = []

    def _respond(self, req):
        self.requests.append(req)
        if self.error is not None:
            raise self.error
        return pb.GetBaseImageDefaultsResponse(
            defaults=pb.BaseImageDefaults(
                workspace_id="ws-1",
                base_image_version="v1",
                base_image_id="sandbox",
                user="tenki",
                workdir="/home/tenki",
                available_base_image_versions=["v1", "v2"],
                template=pb.TemplateBaseImageDefaults(
                    base_image_version="v2",
                    base_image_id="sandbox-v2",
                    spec_version="sandbox.template.v1",
                    user="sandbox",
                    workdir="/home/sandbox",
                    git_workdir="/home/sandbox/app",
                ),
            ),
            warnings=[
                pb.SandboxWarning(code=pb.SANDBOX_WARNING_CODE_BASE_IMAGE_V1_DEPRECATED, message="base v1 is deprecated")
            ],
        )

    def get_base_image_defaults(self, req):
        return self._respond(req)


class _AsyncBaseImageDefaultsRPC(_BaseImageDefaultsRPC):
    async def get_base_image_defaults(self, req):
        return self._respond(req)


_WANT_DEFAULTS = BaseImageDefaults(
    workspace_id="ws-1",
    base_image_version="v1",
    base_image_id="sandbox",
    user="tenki",
    workdir="/home/tenki",
    template=TemplateBaseImageDefaults(
        base_image_version="v2",
        base_image_id="sandbox-v2",
        spec_version="sandbox.template.v1",
        user="sandbox",
        workdir="/home/sandbox",
        git_workdir="/home/sandbox/app",
    ),
    available_base_image_versions=("v1", "v2"),
    warnings=(SandboxWarning(code=SandboxWarningCode.BASE_IMAGE_V1_DEPRECATED, message="base v1 is deprecated"),),
)


@pytest.mark.parametrize(
    ("error", "want", "want_error"),
    [
        pytest.param(
            FakeRPCError("PERMISSION_DENIED", "not a member of this workspace"),
            None,
            PermissionDeniedError,
            id="When_the_server_refuses_then_should_raise_the_mapped_error",
        ),
        pytest.param(None, _WANT_DEFAULTS, None, id="When_the_workspace_has_defaults_then_should_return_them"),
    ],
)
def test_client_get_base_image_defaults(error, want, want_error):
    rpc = _BaseImageDefaultsRPC(error)
    got, raised = None, None

    try:
        got = Client(rpc=rpc).get_base_image_defaults(workspace_id=" ws-1 ")
    except Exception as err:  # noqa: BLE001
        raised = type(err)

    assert (got, raised, [req.workspace_id for req in rpc.requests]) == (want, want_error, ["ws-1"])


@pytest.mark.parametrize(
    ("error", "want", "want_error"),
    [
        pytest.param(
            FakeRPCError("PERMISSION_DENIED", "not a member of this workspace"),
            None,
            PermissionDeniedError,
            id="When_the_server_refuses_then_should_raise_the_mapped_error",
        ),
        pytest.param(None, _WANT_DEFAULTS, None, id="When_the_workspace_has_defaults_then_should_return_them"),
    ],
)
async def test_async_client_get_base_image_defaults(error, want, want_error):
    rpc = _AsyncBaseImageDefaultsRPC(error)
    got, raised = None, None

    try:
        got = await AsyncClient(rpc=rpc).get_base_image_defaults()
    except Exception as err:  # noqa: BLE001
        raised = type(err)

    assert (got, raised, [req.workspace_id for req in rpc.requests]) == (want, want_error, [""])

