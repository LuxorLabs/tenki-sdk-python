from __future__ import annotations

from types import SimpleNamespace
from unittest.mock import AsyncMock, Mock

import pytest

from tenki_sandbox import (
    Client,
    ContainerImageNotReadyError,
    ContainerImageUnsupportedError,
    ContainerImageWaitTimeoutError,
    CreateContainerImage,
    SandboxError,
)
from tenki_sandbox._pb import pb, template_pb
from tenki_sandbox.aio import AsyncClient

BUILD_ID = "01a23a41-a2e7-7abc-a8d4-64154c920c8e"


class FakeRPCError(Exception):
    def __init__(self, code_name: str, details: str):
        super().__init__(details)
        self._code_name = code_name
        self._details = details

    def code(self):
        return type("Code", (), {"name": self._code_name})()

    def details(self):
        return self._details


def _not_ready():
    return FakeRPCError(
        "FAILED_PRECONDITION",
        f"IMAGE_NOT_READY: the container image is being prepared; follow template build {BUILD_ID} or retry the create",
    )


def _build(state, failure=None):
    return template_pb.GetTemplateBuildResponse(
        build=template_pb.TemplateBuild(
            id=BUILD_ID,
            template_id="template-1",
            state=state,
            failure=failure,
            events=[template_pb.TemplateBuildEvent(log=template_pb.TemplateBuildLogEvent(phase="image", data="pulled"))],
        )
    )


class FakeRPC:
    def __init__(self, build_state=template_pb.TEMPLATE_BUILD_STATE_READY, failure=None, not_ready_creates=1):
        self.creates = []
        self.build_requests = []
        self.build_state = build_state
        self.failure = failure
        self.not_ready_creates = not_ready_creates

    def create_session(self, req):
        self.creates.append(req)
        if len(self.creates) <= self.not_ready_creates:
            raise _not_ready()
        return pb.CreateSessionResponse(session=pb.SandboxSession(id="session-1", state=pb.SESSION_STATE_RUNNING))

    def get_template_build(self, req):
        self.build_requests.append(req)
        return _build(self.build_state, self.failure)


class AsyncFakeRPC(FakeRPC):
    async def create_session(self, req):
        return FakeRPC.create_session(self, req)

    async def get_template_build(self, req):
        return FakeRPC.get_template_build(self, req)


@pytest.mark.parametrize("elapsed", [10, 11])
@pytest.mark.parametrize("asynchronous", [False, True])
async def test_create_stops_before_waiting_when_image_budget_expires(elapsed, asynchronous, monkeypatch):
    rpc = AsyncFakeRPC() if asynchronous else FakeRPC()
    client = AsyncClient(rpc=rpc) if asynchronous else Client(rpc=rpc)
    wait = AsyncMock() if asynchronous else Mock()
    monkeypatch.setattr(client.templates, "wait_build", wait)
    clock = SimpleNamespace(monotonic=iter([100, 100 + elapsed]).__next__)
    monkeypatch.setattr("tenki_sandbox.client.time", clock)
    monkeypatch.setattr("tenki_sandbox.aio.client.time", clock)

    with pytest.raises(TimeoutError, match="^Image preparation timed out$") as raised:
        if asynchronous:
            await client.create(container_image="alpine", timeout=10)
        else:
            client.create(container_image="alpine", timeout=10)

    assert isinstance(raised.value, ContainerImageWaitTimeoutError)
    assert isinstance(raised.value, SandboxError)
    assert raised.value.__suppress_context__
    wait.assert_not_called()
    assert len(rpc.creates) == 1
    assert rpc.build_requests == []


@pytest.mark.parametrize("asynchronous", [False, True])
async def test_image_budget_expires_during_wait(asynchronous, monkeypatch):
    rpc = AsyncFakeRPC() if asynchronous else FakeRPC()
    client = AsyncClient(rpc=rpc) if asynchronous else Client(rpc=rpc)
    clock = SimpleNamespace(monotonic=iter([100, 110]).__next__)
    module = "tenki_sandbox.aio.resources" if asynchronous else "tenki_sandbox.resources"
    monkeypatch.setattr(module + ".time", clock)

    with pytest.raises(ContainerImageWaitTimeoutError, match="^Image preparation timed out$") as raised:
        if asynchronous:
            await client.create(container_image="alpine", timeout=10)
        else:
            client.create(container_image="alpine", timeout=10)

    assert raised.value.__suppress_context__
    assert len(rpc.creates) == 1
    assert rpc.build_requests == []


@pytest.mark.parametrize("asynchronous", [False, True])
async def test_image_wait_preserves_event_handler_timeout(asynchronous):
    timeout = TimeoutError("handler timed out")

    def on_event(event):
        raise timeout

    image = CreateContainerImage("alpine", on_build_event=on_event)
    with pytest.raises(TimeoutError) as raised:
        if asynchronous:
            await AsyncClient(rpc=AsyncFakeRPC()).create(container_image=image)
        else:
            Client(rpc=FakeRPC()).create(container_image=image)

    assert raised.value is timeout


@pytest.mark.parametrize("asynchronous", [False, True])
async def test_standalone_build_timeout_keeps_build_id(asynchronous):
    with pytest.raises(TimeoutError, match=f"^timeout waiting for template build {BUILD_ID}$") as raised:
        if asynchronous:
            await AsyncClient(rpc=AsyncFakeRPC()).templates.wait_build(BUILD_ID, timeout=0)
        else:
            Client(rpc=FakeRPC()).templates.wait_build(BUILD_ID, timeout=0)

    assert not isinstance(raised.value, ContainerImageWaitTimeoutError)


def test_create_waits_for_the_image_build_then_retries():
    rpc = FakeRPC()
    events = []

    sandbox = Client(rpc=rpc).create(
        container_image=CreateContainerImage(" python:3.12-slim ", credential="cred-1", on_build_event=events.append)
    )

    assert sandbox.id == "session-1"
    assert len(rpc.creates) == 2
    image = rpc.creates[0].container_image
    assert (image.ref, image.credential_id, image.fail_if_not_ready) == ("python:3.12-slim", "cred-1", True)
    assert not rpc.creates[0].HasField("registry_ref")
    assert not rpc.creates[0].HasField("cpu_cores")
    assert rpc.build_requests[0].build_id == BUILD_ID
    assert [event.data for event in events] == ["pulled"]


def test_fail_if_not_ready_raises_with_the_build():
    rpc = FakeRPC(not_ready_creates=99)

    with pytest.raises(ContainerImageNotReadyError) as raised:
        Client(rpc=rpc).create(container_image=CreateContainerImage("python:3.12-slim", fail_if_not_ready=True))

    assert raised.value.build_id == BUILD_ID
    assert rpc.build_requests == []


def test_failed_build_raises_the_image_failure():
    rpc = FakeRPC(
        build_state=template_pb.TEMPLATE_BUILD_STATE_FAILED,
        failure=template_pb.TemplateBuildFailure(code="IMAGE_NO_SHELL", message="the image has no /bin/sh"),
    )

    with pytest.raises(ContainerImageUnsupportedError):
        Client(rpc=rpc).create(container_image="gcr.io/distroless/static")
    assert len(rpc.creates) == 1


def test_container_image_conflicts_with_other_sources():
    with pytest.raises(ValueError, match="only one of image, container_image"):
        Client(rpc=FakeRPC()).create(container_image="python:3.12-slim", image="pub/polyglot:prod")


async def test_async_create_waits_for_the_image_build_then_retries():
    rpc = AsyncFakeRPC()

    sandbox = await AsyncClient(rpc=rpc).create(container_image="python:3.12-slim")

    assert sandbox.id == "session-1"
    assert len(rpc.creates) == 2
    assert rpc.build_requests[0].build_id == BUILD_ID


@pytest.mark.parametrize("timeout,cap", [(None, 3600), (10, 10), (7200, 3600)])
def test_image_build_wait_budget(timeout, cap, monkeypatch):
    client = Client(rpc=FakeRPC(not_ready_creates=2))
    waits = []
    monkeypatch.setattr(client.templates, "wait_build", lambda build, **kw: waits.append(kw["timeout"]))
    session = client.create(container_image="alpine", timeout=timeout)
    assert session.id == "session-1"
    assert len(waits) == 2
    assert all(cap - 1 <= value <= cap for value in waits)


@pytest.mark.parametrize("timeout,cap", [(None, 3600), (10, 10), (7200, 3600)])
async def test_async_image_build_wait_budget(timeout, cap, monkeypatch):
    client = AsyncClient(rpc=AsyncFakeRPC(not_ready_creates=2))
    waits = []

    async def capture(build, **kw):
        waits.append(kw["timeout"])

    monkeypatch.setattr(client.templates, "wait_build", capture)
    session = await client.create(container_image="alpine", timeout=timeout)
    assert session.id == "session-1"
    assert len(waits) == 2
    assert all(cap - 1 <= value <= cap for value in waits)
