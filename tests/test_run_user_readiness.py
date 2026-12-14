from __future__ import annotations

import grpc
import pytest

from tenki_sandbox._pb import pb

from test_run_user import HostRPC


class StillCreating(grpc.RpcError):
    def code(self):
        return grpc.StatusCode.FAILED_PRECONDITION

    def details(self):
        return "session is not running (state=CREATING)"

    def __str__(self):
        return self.details()


class ProvisioningHostRPC(HostRPC):
    """The first credential call lands while the session is still being placed, as right after create(wait=False)."""

    def __init__(self):
        super().__init__()
        self.calls = 0

    def create_session_credential(self, req):
        self.calls += 1
        if self.calls == 1:
            raise StillCreating()
        return super().create_session_credential(req)


def test_user_exec_waits_for_a_session_still_being_placed():
    from test_process_fs_preview import create_test_sandbox

    rpc = ProvisioningHostRPC()
    sandbox = create_test_sandbox(rpc)
    try:
        result = sandbox.exec("id", user="root")
    except Exception as err:  # noqa: BLE001
        raise AssertionError(f"exec(user='root') gave up on the first credential call: {type(err).__name__}: {err}") from err
    assert result.ok
    assert rpc.calls >= 2


def test_user_exec_on_a_released_sandbox_reports_the_release():
    from test_process_fs_preview import create_test_sandbox

    sandbox = create_test_sandbox(HostRPC())
    sandbox.release()
    with pytest.raises(RuntimeError, match="closed or released"):
        sandbox.exec("id", user="root")


class PlacingHostRPC(HostRPC):
    """Credentials arrive with the route NOT_READY and no host support until the session is placed."""

    def __init__(self, not_ready: int = 1, final=pb.DATA_PLANE_ROUTE_STATUS_VERIFIED):
        super().__init__()
        self.not_ready = not_ready
        self.final = final
        self.calls = 0

    def create_session_credential(self, req):
        self.calls += 1
        if self.calls <= self.not_ready:
            return pb.CreateSessionCredentialResponse(
                route_status=pb.DATA_PLANE_ROUTE_STATUS_NOT_READY,
                credential=pb.SessionCredential(credential="cert", run_as_user_supported=False),
            )
        resp = super().create_session_credential(req)
        resp.route_status = self.final
        return resp


def test_user_exec_keeps_waiting_while_the_route_is_not_ready():
    from test_process_fs_preview import create_test_sandbox

    rpc = PlacingHostRPC(not_ready=2)
    sandbox = create_test_sandbox(rpc)
    assert sandbox.exec("id", user="root").ok
    assert rpc.calls == 3


def test_user_exec_on_a_failed_route_reports_the_data_plane_not_the_host():
    from test_process_fs_preview import create_test_sandbox

    rpc = PlacingHostRPC(not_ready=0, final=pb.DATA_PLANE_ROUTE_STATUS_FAILED)
    sandbox = create_test_sandbox(rpc)
    with pytest.raises(RuntimeError, match=r"data-plane endpoint unavailable \(route status DATA_PLANE_ROUTE_STATUS_FAILED\)"):
        sandbox.exec("id", user="root")
    assert rpc.run_starts == []


async def test_async_user_exec_keeps_waiting_while_the_route_is_not_ready():
    from test_process_fs_preview import _sandbox
    from test_run_user import AsyncHostRPC

    class AsyncPlacingHostRPC(AsyncHostRPC):
        def __init__(self):
            super().__init__()
            self.calls = 0

        async def create_session_credential(self, req):
            self.calls += 1
            if self.calls == 1:
                return pb.CreateSessionCredentialResponse(
                    route_status=pb.DATA_PLANE_ROUTE_STATUS_NOT_READY,
                    credential=pb.SessionCredential(credential="cert", run_as_user_supported=False),
                )
            return await super().create_session_credential(req)

    rpc = AsyncPlacingHostRPC()
    sandbox = await _sandbox(rpc)
    assert (await sandbox.exec("id", user="root")).ok
    assert rpc.calls == 2


def test_user_exec_waits_for_placement_even_with_a_remembered_endpoint_hint(monkeypatch):
    from test_process_fs_preview import create_test_sandbox

    rpc = PlacingHostRPC(not_ready=2)
    sandbox = create_test_sandbox(rpc)
    # A transport bootstrapped from a hint makes _renew_data_plane report that hint for an endpoint-less NOT_READY;
    # the placement wait must read the engine's response instead, so it must never consult that method.
    def hinted_renew():
        raise AssertionError("the placement wait consulted the hint-reporting _renew_data_plane")

    monkeypatch.setattr(sandbox, "_renew_data_plane", hinted_renew)
    assert sandbox.exec("id", user="root").ok
    assert rpc.calls == 3
