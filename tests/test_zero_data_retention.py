import pytest

from tenki_sandbox._convert import sandbox_info
from tenki_sandbox._internal.proto.tenki.sandbox.v1 import sandbox_pb2 as pb
from tenki_sandbox.models import SandboxInfo
from tenki_sandbox.sandbox import Sandbox
from tenki_sandbox.aio.sandbox import AsyncSandbox


@pytest.mark.parametrize("enabled", [False, True])
def test_zero_data_retention(enabled):
    info = sandbox_info(pb.SandboxSession(id="synthetic-session", zero_data_retention=enabled))
    assert info.zero_data_retention is enabled
    for cls in (Sandbox, AsyncSandbox):
        sandbox = object.__new__(cls)
        sandbox._info = info
        assert sandbox.zero_data_retention is enabled
        sandbox._info = SandboxInfo(id="synthetic-session")
        assert sandbox.zero_data_retention is False
