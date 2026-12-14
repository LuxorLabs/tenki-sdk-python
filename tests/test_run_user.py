from __future__ import annotations

import asyncio
import threading
import time

import grpc
import pytest

from tenki_sandbox._pb import pb
from tenki_sandbox.errors import CapabilityUnavailableError, InvalidArgumentError

from test_process_fs_preview import FakeDataPlaneRPC, _sandbox
from test_process_fs_preview import FakeRPC, create_test_sandbox

EXPECTED = [("root", False), ("", False), ("dev", False), ("root", False), ("", True), ("root", True)]


def _credential(supported: bool) -> pb.CreateSessionCredentialResponse:
    return pb.CreateSessionCredentialResponse(
        credential=pb.SessionCredential(credential="cert", run_as_user_supported=supported)
    )


def _answer(answers: list[bool], renewal: int, supported: bool) -> bool:
    return answers[min(renewal, len(answers)) - 1] if answers else supported


class HostRPC(FakeRPC):
    """Renewed credentials carry the host's run-as-user support; the one from create predates placement.

    answers, when set, replaces supported per renewal: the nth renewal says answers[n-1], and the last answer repeats.
    """

    def __init__(self, supported: bool = True, echo: bool = True, answers: list[bool] | None = None):
        super().__init__()
        self.supported = supported
        self.echo = echo
        self.answers = answers or []
        self.renewals = 0
        self.signals = []

    def create_session_credential(self, req):
        self.renewals += 1
        return _credential(_answer(self.answers, self.renewals, self.supported))

    def close(self):
        pass

    def run(self, requests):
        if self.echo:
            yield from super().run(requests)
            return
        # An old host: it starts the run without echoing the user, then honours the signals it is sent.
        first = next(requests)
        self.run_starts.append(first.start)
        yield pb.RunResponse(started=pb.RunStarted(pid=42))
        for request in requests:
            if request.WhichOneof("payload") == "signal":
                self.signals.append(request.signal.signal)
        yield pb.RunResponse(exit=pb.RunExit(exit_code=-1, signal="killed", reason="exit"))


class AsyncHostRPC(FakeDataPlaneRPC):
    def __init__(self, supported: bool = True, echo: bool = True, answers: list[bool] | None = None):
        super().__init__()
        self.supported = supported
        self.echo = echo
        self.answers = answers or []
        self.renewals = 0
        self.signals = []

    async def create_session_credential(self, req):
        self.renewals += 1
        return _credential(_answer(self.answers, self.renewals, self.supported))

    def run(self, requests):
        if self.echo:
            return super().run(requests)

        # An old host: it starts the run without echoing the user, then honours the signals it is sent.
        async def gen():
            first = await requests.__anext__()
            self.run_starts.append(first.start)
            yield pb.RunResponse(started=pb.RunStarted(pid=42))
            async for request in requests:
                if request.WhichOneof("payload") == "signal":
                    self.signals.append(request.signal.signal)
            yield pb.RunResponse(exit=pb.RunExit(exit_code=-1, signal="killed", reason="exit"))

        return gen()


def test_exec_user_sets_the_run_field():
    rpc = HostRPC()
    sandbox = create_test_sandbox(rpc)
    sandbox.exec("id", user="root")
    sandbox.exec("id")
    assert sandbox.start("id", user="dev").wait().ok
    sandbox.shell("id", user="root")
    sandbox.exec("id", privileged=True)
    sandbox.exec("id", privileged=True, user="root")
    assert [(s.user, s.privileged) for s in rpc.run_starts] == EXPECTED
    assert rpc.renewals == 1, "one renewal settles the credential handed out before placement"


def test_exec_refuses_privileged_as_another_user_before_sending():
    rpc = HostRPC()
    sandbox = create_test_sandbox(rpc)
    with pytest.raises(ValueError, match='privileged runs as root.*not "tenki"'):
        sandbox.exec("id", privileged=True, user="tenki")
    with pytest.raises(InvalidArgumentError, match="privileged runs as root"):
        sandbox.start("id", privileged=True, user="tenki")
    assert rpc.renewals == 0, "the conflict is refused before any credential renewal"
    assert rpc.run_starts == []


def test_exec_user_refuses_an_unsupported_host_before_running():
    rpc = HostRPC(supported=False)
    sandbox = create_test_sandbox(rpc)
    with pytest.raises(CapabilityUnavailableError, match="does not support running commands as a user$"):
        sandbox.exec("id", user="root")
    assert rpc.run_starts == []
    assert sandbox.exec("id").ok


def test_exec_user_follows_the_host_answer_of_each_renewal():
    rpc = HostRPC(answers=[True, False, False, False, True])
    sandbox = create_test_sandbox(rpc)
    assert sandbox.exec("id", user="root").ok
    sandbox._renew_data_plane()
    with pytest.raises(CapabilityUnavailableError):
        sandbox.exec("id", user="dev")
    assert sandbox.exec("id", privileged=True).ok
    with pytest.raises(CapabilityUnavailableError):
        sandbox.exec("id", user="root")
    assert sandbox.exec("id", user="dev").ok
    assert [(s.user, s.privileged) for s in rpc.run_starts] == [("root", False), ("", True), ("dev", False)]
    assert rpc.renewals == 5


def test_exec_user_kills_a_run_the_host_did_not_start_as_the_user():
    rpc = HostRPC(echo=False)
    sandbox = create_test_sandbox(rpc)
    with pytest.raises(CapabilityUnavailableError, match="does not support running commands as a user; the command was stopped"):
        sandbox.exec("id", user="root")
    assert rpc.signals == [pb.RunSignal.SIG_KILL]
    rpc.echo = True  # the fake host's later runs answer normally
    assert sandbox.exec("id").ok, "the sandbox keeps working after a refused run"


async def test_async_exec_user_sets_the_run_field():
    rpc = AsyncHostRPC()
    sandbox = await _sandbox(rpc)
    await sandbox.exec("id", user="root")
    await sandbox.exec("id")
    proc = await sandbox.start("id", user="dev")
    assert (await proc.wait()).ok
    await sandbox.shell("id", user="root")
    await sandbox.exec("id", privileged=True)
    await sandbox.exec("id", privileged=True, user="root")
    assert [(s.user, s.privileged) for s in rpc.run_starts] == EXPECTED
    assert rpc.renewals == 1


async def test_async_exec_refuses_privileged_as_another_user_before_sending():
    rpc = AsyncHostRPC()
    sandbox = await _sandbox(rpc)
    with pytest.raises(ValueError, match="privileged runs as root"):
        await sandbox.exec("id", privileged=True, user="tenki")
    assert rpc.run_starts == []


async def test_async_exec_user_refuses_an_unsupported_host_before_running():
    rpc = AsyncHostRPC(supported=False)
    sandbox = await _sandbox(rpc)
    with pytest.raises(CapabilityUnavailableError, match="does not support running commands as a user$"):
        await sandbox.exec("id", user="root")
    assert rpc.run_starts == []
    assert (await sandbox.exec("id")).ok


async def test_async_exec_user_follows_the_host_answer_of_each_renewal():
    rpc = AsyncHostRPC(answers=[True, False, False, False, True])
    sandbox = await _sandbox(rpc)
    assert (await sandbox.exec("id", user="root")).ok
    await sandbox._renew_data_plane()
    with pytest.raises(CapabilityUnavailableError):
        await sandbox.exec("id", user="dev")
    assert (await sandbox.exec("id", privileged=True)).ok
    with pytest.raises(CapabilityUnavailableError):
        await sandbox.exec("id", user="root")
    assert (await sandbox.exec("id", user="dev")).ok
    assert [(s.user, s.privileged) for s in rpc.run_starts] == [("root", False), ("", True), ("dev", False)]
    assert rpc.renewals == 5


async def test_async_exec_user_kills_a_run_the_host_did_not_start_as_the_user():
    rpc = AsyncHostRPC(echo=False)
    sandbox = await _sandbox(rpc)
    with pytest.raises(CapabilityUnavailableError, match="the command was stopped"):
        await sandbox.exec("id", user="root")
    assert rpc.signals == [pb.RunSignal.SIG_KILL]
    rpc.echo = True  # the fake host's later runs answer normally
    assert (await sandbox.exec("id")).ok, "the sandbox keeps working after a refused run"


class _DeafCall:
    """A run on an old host that ignores SIGKILL: it never exits until the client cancels the call."""

    def __init__(self, rpc, requests):
        self._rpc = rpc
        self._cancelled = threading.Event()
        self._sent_started = False
        threading.Thread(target=self._drain, args=(requests,), daemon=True).start()

    def _drain(self, requests):
        self._rpc.run_starts.append(next(requests).start)
        for request in requests:
            if request.WhichOneof("payload") == "signal":
                self._rpc.signals.append(request.signal.signal)

    def __iter__(self):
        return self

    def __next__(self):
        if not self._sent_started:
            self._sent_started = True
            return pb.RunResponse(started=pb.RunStarted(pid=42))
        self._cancelled.wait(10)
        raise _Cancelled()

    def cancel(self):
        self._cancelled.set()

    close = cancel


class _Cancelled(grpc.RpcError):
    def code(self):
        return grpc.StatusCode.CANCELLED

    def details(self):
        return "cancelled"


class DeafHostRPC(HostRPC):
    def __init__(self):
        super().__init__(echo=False)
        self.deaf = True

    def run(self, requests):
        if self.deaf:
            self.deaf = False
            return _DeafCall(self, requests)
        return super().run(requests)


def test_exec_user_stops_waiting_for_a_host_that_ignores_the_kill(monkeypatch):
    import tenki_sandbox.process as process

    monkeypatch.setattr(process, "_REFUSED_RUN_STOP_TIMEOUT", 0.2)
    rpc = DeafHostRPC()
    rpc.echo = True
    sandbox = create_test_sandbox(rpc)
    started = time.monotonic()
    with pytest.raises(CapabilityUnavailableError, match="the command was stopped"):
        sandbox.exec("id", user="root")
    assert time.monotonic() - started < 5
    assert rpc.signals == [pb.RunSignal.SIG_KILL]
    rpc.echo = True  # the fake host's later runs answer normally
    assert sandbox.exec("id").ok, "the sandbox keeps working after a refused run"


class _AsyncDeafCall:
    """An old host that ignores SIGKILL on the async transport: cancelling the call ends it with CancelledError."""

    def __init__(self, rpc, requests):
        self._rpc = rpc
        self._requests = requests
        self._cancelled = asyncio.Event()
        self._sent_started = False
        self._drainer = None

    async def _drain(self):
        self._rpc.run_starts.append((await self._requests.__anext__()).start)
        async for request in self._requests:
            if request.WhichOneof("payload") == "signal":
                self._rpc.signals.append(request.signal.signal)

    def __aiter__(self):
        return self

    async def __anext__(self):
        if not self._sent_started:
            self._sent_started = True
            self._drainer = asyncio.create_task(self._drain())
            return pb.RunResponse(started=pb.RunStarted(pid=42))
        await self._cancelled.wait()
        raise asyncio.CancelledError()

    def cancel(self):
        self._cancelled.set()

    async def aclose(self):
        self.cancel()


class AsyncDeafHostRPC(AsyncHostRPC):
    def __init__(self):
        super().__init__()
        self.deaf = True

    def run(self, requests):
        if self.deaf:
            self.deaf = False
            return _AsyncDeafCall(self, requests)
        return super().run(requests)


async def test_async_exec_user_stops_waiting_for_a_host_that_ignores_the_kill(monkeypatch):
    import tenki_sandbox.aio.process as aio_process

    monkeypatch.setattr(aio_process, "_REFUSED_RUN_STOP_TIMEOUT", 0.2)
    rpc = AsyncDeafHostRPC()
    sandbox = await _sandbox(rpc)
    started = time.monotonic()
    with pytest.raises(CapabilityUnavailableError, match="the command was stopped"):
        await sandbox.exec("id", user="root")
    assert time.monotonic() - started < 5
    assert rpc.signals == [pb.RunSignal.SIG_KILL]
    assert (await sandbox.exec("id")).ok, "the sandbox keeps working after a refused run"


def test_file_calls_with_a_user_refuse_a_host_without_file_users():
    # The host runs commands as a user, but file calls are a separate capability.
    rpc = HostRPC(supported=True)
    sandbox = create_test_sandbox(rpc)
    for call in (
        lambda: sandbox.fs.read_bytes("a", user="root"),
        lambda: sandbox.fs.write_bytes("a", b"x", user="root"),
        lambda: sandbox.fs.stat("a", user="root"),
        lambda: sandbox.fs.list("/", user="root"),
        # Refused when called, before the first chunk is pulled.
        lambda: sandbox.fs.read_stream("a", user="root"),
    ):
        with pytest.raises(CapabilityUnavailableError, match="does not support file calls as a user$"):
            call()


FILE_CALLS = [
    "write dev",
    "read_stream dev",
    "stat root",
    "list root",
    "mkdir dev",
    "write_stream root",
    "remove dev",
    "read ",
]


class FileHostRPC(HostRPC):
    """Takes file calls as a user and records each as "<operation> <user>"; readiness probes are not recorded."""

    def __init__(self):
        super().__init__()
        self.file_calls = []

    def create_session_credential(self, req):
        resp = super().create_session_credential(req)
        resp.credential.file_user_supported = True
        return resp

    def write_file(self, req):
        self.file_calls.append(f"write {req.user}")
        return super().write_file(req)

    def read_file(self, req):
        self.file_calls.append(f"read {req.user}")
        return super().read_file(req)

    def read_file_stream(self, req):
        self.file_calls.append(f"read_stream {req.user}")
        return super().read_file_stream(req)

    def write_file_stream(self, requests):
        def recorded():
            for frame in requests:
                if frame.WhichOneof("payload") == "start":
                    self.file_calls.append(f"write_stream {frame.start.user}")
                yield frame

        return super().write_file_stream(recorded())

    def stat(self, req):
        if req.path != "/home/tenki":
            self.file_calls.append(f"stat {req.user}")
        return super().stat(req)

    def list(self, req):
        self.file_calls.append(f"list {req.user}")
        return super().list(req)

    def mkdir(self, req):
        self.file_calls.append(f"mkdir {req.user}")
        return pb.MkdirResponse()

    def remove(self, req):
        self.file_calls.append(f"remove {req.user}")
        return pb.RemoveResponse()


class AsyncFileHostRPC(AsyncHostRPC):
    def __init__(self):
        super().__init__()
        self.file_calls = []

    async def create_session_credential(self, req):
        resp = await super().create_session_credential(req)
        resp.credential.file_user_supported = True
        return resp

    async def write_file(self, req):
        self.file_calls.append(f"write {req.user}")
        return await super().write_file(req)

    async def read_file(self, req):
        self.file_calls.append(f"read {req.user}")
        return await super().read_file(req)

    def read_file_stream(self, req):
        self.file_calls.append(f"read_stream {req.user}")
        return super().read_file_stream(req)

    async def write_file_stream(self, requests):
        async def recorded():
            async for frame in requests:
                if frame.WhichOneof("payload") == "start":
                    self.file_calls.append(f"write_stream {frame.start.user}")
                yield frame

        return await super().write_file_stream(recorded())

    async def stat(self, req):
        if req.path != "/home/tenki":
            self.file_calls.append(f"stat {req.user}")
        return await super().stat(req)

    async def list(self, req):
        self.file_calls.append(f"list {req.user}")
        return await super().list(req)

    async def mkdir(self, req):
        self.file_calls.append(f"mkdir {req.user}")
        return await super().mkdir(req)

    async def remove(self, req):
        self.file_calls.append(f"remove {req.user}")
        return await super().remove(req)


def test_file_calls_with_a_user_send_each_calls_user():
    rpc = FileHostRPC()
    sandbox = create_test_sandbox(rpc)
    sandbox.fs.write_bytes("a", b"xy", user="dev")
    assert b"".join(sandbox.fs.read_stream("a", user="dev")) == b"xy"
    sandbox.fs.stat("a", user="root")
    sandbox.fs.list("/", user="root")
    sandbox.fs.mkdir("d", user="dev")
    sandbox.fs.write_stream("b", [b"y"], user="root")
    sandbox.fs.remove("d", user="dev")
    assert sandbox.fs.read_bytes("a") == b"xy"
    assert rpc.file_calls == FILE_CALLS


async def test_async_file_calls_with_a_user_send_each_calls_user():
    rpc = AsyncFileHostRPC()
    sandbox = await _sandbox(rpc)
    await sandbox.fs.write_bytes("a", b"xy", user="dev")
    assert b"".join([chunk async for chunk in sandbox.fs.read_stream("a", user="dev")]) == b"xy"
    await sandbox.fs.stat("a", user="root")
    await sandbox.fs.list("/", user="root")
    await sandbox.fs.mkdir("d", user="dev")
    await sandbox.fs.write_stream("b", [b"y"], user="root")
    await sandbox.fs.remove("d", user="dev")
    assert await sandbox.fs.read_bytes("a") == b"xy"
    assert rpc.file_calls == FILE_CALLS
