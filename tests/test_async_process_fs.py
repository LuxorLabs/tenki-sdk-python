from __future__ import annotations

import grpc
import pytest

from tenki_sandbox import AsyncClient, CommandFailedError
from tenki_sandbox import errors
from tenki_sandbox._pb import pb

from _async_fakes import FakeControlRPC


class FakeDataPlaneRPC(FakeControlRPC):
    """Serves both control-plane and data-plane RPCs (async transport contract)."""

    def __init__(self):
        super().__init__()
        self.files: dict[str, bytes] = {}
        self.run_starts = []
        self.next_exit_code = 0
        self.disk_total_bytes = 0
        self.disk_available_bytes = 0
        self.disk_min_available_bytes = 0
        self.followups: list[str] = []
        self.stdin_data = b""

    def run(self, requests):
        # Yield output immediately without draining stdin (matches the sync base
        # FakeRPC); a stdin-close may never arrive for start()-without-input.
        async def gen():
            first = await requests.__anext__()
            self.run_starts.append(first.start)
            yield pb.RunResponse(started=pb.RunStarted(pid=42, user=first.start.user))
            yield pb.RunResponse(stdout=b"hello\n")
            yield pb.RunResponse(stderr=b"warn\n")
            yield pb.RunResponse(
                exit=pb.RunExit(
                    exit_code=self.next_exit_code,
                    duration_ms=12,
                    reason="exit",
                    disk_total_bytes=self.disk_total_bytes,
                    disk_available_bytes=self.disk_available_bytes,
                    disk_min_available_bytes=self.disk_min_available_bytes,
                )
            )

        return gen()

    async def write_file(self, req):
        self.files[req.path] = bytes(req.content)
        return pb.WriteFileResponse(path=req.path, size_bytes=len(req.content))

    async def read_file(self, req):
        return pb.ReadFileResponse(path=req.path, content=self.files[req.path])

    def read_file_stream(self, req):
        data = self.files[req.path]

        async def gen():
            yield pb.ReadFileStreamResponse(data=data[:1])
            yield pb.ReadFileStreamResponse(data=data[1:], eof=True, total_size=len(data))

        return gen()

    async def write_file_stream(self, requests):
        path = None
        buf = b""
        async for frame in requests:
            kind = frame.WhichOneof("payload")
            if kind == "start":
                path = frame.start.path
            elif kind == "data":
                buf += bytes(frame.data)
        if path is not None:
            self.files[path] = buf
        return pb.WriteFileStreamResponse(path=path or "", bytes_written=len(buf))

    async def stat(self, req):
        if req.path not in self.files:
            return pb.StatResponse(exists=False)
        return pb.StatResponse(exists=True, size=len(self.files[req.path]), mode=0o644, is_dir=False)

    async def mkdir(self, req):
        return pb.MkdirResponse()

    async def remove(self, req):
        return pb.RemoveResponse()

    async def list(self, req):
        return pb.ListResponse(entries=[pb.ListEntry(name="a.txt", size=3, mode=0o644)])


async def _sandbox(rpc):
    sandbox = await AsyncClient(rpc=rpc).create(workspace_id="ws-1", wait=False)
    sandbox._data_plane_rpc = rpc  # bypass live data-plane bootstrap
    return sandbox


async def test_async_exec_collects_output_and_check():
    rpc = FakeDataPlaneRPC()
    sandbox = await _sandbox(rpc)

    result = await sandbox.exec("python3", "-c", "print(1)", check=True)
    assert result.ok
    assert result.stdout_text == "hello\n"
    assert result.stderr_text == "warn\n"
    assert list(rpc.run_starts[-1].cmd) == ["python3", "-c", "print(1)"]

    rpc.next_exit_code = 2
    with pytest.raises(CommandFailedError):
        await sandbox.exec("false", check=True)


async def test_async_start_passes_cwd_through():
    rpc = FakeDataPlaneRPC()
    sandbox = await _sandbox(rpc)
    proc = await sandbox.start("python3", cwd="www")
    assert (await proc.wait()).ok
    result = await sandbox.exec("ls", cwd="/home/tenki/app")
    assert result.ok

    assert rpc.run_starts[0].cwd == "www"
    assert rpc.run_starts[1].cwd == "/home/tenki/app"


async def test_async_exec_missing_cwd_maps_file_not_found_and_passes_through():
    rpc = CwdErrorDataPlaneRPC(
        {
            "missing": RunRpcError(
                grpc.StatusCode.NOT_FOUND,
                "cwd /home/tenki/missing: no such file or directory",
            )
        }
    )
    sandbox = await _sandbox(rpc)

    with pytest.raises(errors.FileNotFoundError):
        await sandbox.exec("pwd", cwd="missing")

    assert rpc.run_starts[0].cwd == "missing"


async def test_async_exec_traversal_cwd_passes_through_and_surfaces_error():
    rpc = CwdErrorDataPlaneRPC(
        {
            "../outside": RunRpcError(
                grpc.StatusCode.INVALID_ARGUMENT,
                "cwd ../outside: invalid argument",
            )
        }
    )
    sandbox = await _sandbox(rpc)

    with pytest.raises(errors.SandboxError, match="invalid argument"):
        await sandbox.exec("pwd", cwd="../outside")

    assert rpc.run_starts[0].cwd == "../outside"


async def test_async_pid_is_lenient_on_timeout(monkeypatch):
    # pid() must return None (never raise) when the start ack never arrives,
    # matching sync's best-effort pid(); _wait_started keeps raising.
    from tenki_sandbox.aio import process as proc_mod

    monkeypatch.setattr(proc_mod, "_START_TIMEOUT", 0.01)
    proc = proc_mod.AsyncProcess("sess-1", ["true"])  # constructed, never started
    assert await proc.pid() is None
    with pytest.raises(TimeoutError):
        await proc._wait_started()


async def test_async_start_streams_output_and_pid():
    rpc = FakeDataPlaneRPC()
    sandbox = await _sandbox(rpc)
    proc = await sandbox.start("echo", "x")
    assert await proc.pid() == 42
    chunks = [chunk async for chunk in proc.stdout]
    assert b"".join(chunks) == b"hello\n"
    assert (await proc.wait()).exit_code == 0


async def test_async_start_retries_transient_stream_establishment_reset():
    rpc = ResetOnFirstRunRPC()
    sandbox = await _sandbox(rpc)

    proc = await sandbox.start("true")

    assert (await proc.wait()).ok
    assert await proc.pid() == 42
    assert rpc.run_calls == 2


async def test_async_start_retries_unavailable_while_provisioning():
    rpc = UnavailableOnFirstRunRPC()
    sandbox = await _sandbox(rpc)

    proc = await sandbox.start("true")
    assert (await proc.wait()).ok
    assert rpc.run_calls == 2

    rpc = UnavailableOnFirstRunRPC()
    sandbox = await _sandbox(rpc)
    sandbox._data_plane_verified = True

    proc = await sandbox.start("true")
    with pytest.raises(errors.SandboxError, match="503"):
        await proc.wait()
    assert rpc.run_calls == 1


async def test_async_start_skips_readiness_stat_and_marks_first_response_serving():
    rpc = EnsureServingSpyRPC()
    sandbox = await _sandbox(rpc)

    proc = await sandbox.start("true")
    assert (await proc.wait()).ok

    assert rpc.ensure_serving_calls == 0
    assert sandbox._data_plane_verified is True


async def test_async_start_retries_session_not_found_only_while_provisioning():
    rpc = SessionNotFoundOnFirstRunRPC()
    sandbox = await _sandbox(rpc)

    proc = await sandbox.start("true")
    assert (await proc.wait()).ok
    assert rpc.run_calls == 2

    rpc = SessionNotFoundOnFirstRunRPC()
    sandbox = await _sandbox(rpc)
    sandbox._data_plane_verified = True

    proc = await sandbox.start("true")
    with pytest.raises(errors.SessionNotFoundError):
        await proc.wait()
    assert rpc.run_calls == 1


async def test_async_start_does_not_retry_after_first_response():
    rpc = ResetAfterStartedRPC()
    sandbox = await _sandbox(rpc)

    proc = await sandbox.start("true")

    with pytest.raises(errors.SandboxError, match="ECONNRESET"):
        await proc.wait()
    assert rpc.run_calls == 1


class TransientRunError(grpc.RpcError):
    def code(self):
        return grpc.StatusCode.ABORTED

    def details(self):
        return "read ECONNRESET"

    def __str__(self):
        return self.details()


class RunRpcError(grpc.RpcError):
    def __init__(self, code, details):
        super().__init__()
        self._code = code
        self._details = details

    def code(self):
        return self._code

    def details(self):
        return self._details

    def __str__(self):
        return self._details


class CwdErrorDataPlaneRPC(FakeDataPlaneRPC):
    def __init__(self, errors_by_cwd):
        super().__init__()
        self.errors_by_cwd = errors_by_cwd

    def run(self, requests):
        async def gen():
            first = await requests.__anext__()
            self.run_starts.append(first.start)
            err = self.errors_by_cwd.get(first.start.cwd)
            if err is not None:
                raise err
            yield pb.RunResponse(started=pb.RunStarted(pid=42, user=first.start.user))
            yield pb.RunResponse(exit=pb.RunExit(exit_code=0, duration_ms=12, reason="exit"))

        return gen()


class ResetOnFirstRunRPC(FakeDataPlaneRPC):
    def __init__(self):
        super().__init__()
        self.run_calls = 0

    def run(self, requests):
        async def gen():
            first = await requests.__anext__()
            self.run_starts.append(first.start)
            self.run_calls += 1
            if self.run_calls == 1:
                raise TransientRunError()
            yield pb.RunResponse(started=pb.RunStarted(pid=42, user=first.start.user))
            yield pb.RunResponse(exit=pb.RunExit(exit_code=0, duration_ms=12, reason="exit"))

        return gen()


class UnavailableOnFirstRunRPC(ResetOnFirstRunRPC):
    def run(self, requests):
        async def gen():
            first = await requests.__anext__()
            self.run_starts.append(first.start)
            self.run_calls += 1
            if self.run_calls == 1:
                raise RunRpcError(grpc.StatusCode.UNAVAILABLE, "HTTP status 503 Service Unavailable")
            yield pb.RunResponse(started=pb.RunStarted(pid=42, user=first.start.user))
            yield pb.RunResponse(exit=pb.RunExit(exit_code=0, duration_ms=12, reason="exit"))

        return gen()


class ResetAfterStartedRPC(FakeDataPlaneRPC):
    def __init__(self):
        super().__init__()
        self.run_calls = 0

    def run(self, requests):
        async def gen():
            first = await requests.__anext__()
            self.run_starts.append(first.start)
            self.run_calls += 1
            yield pb.RunResponse(started=pb.RunStarted(pid=42, user=first.start.user))
            raise TransientRunError()

        return gen()


class EnsureServingSpyRPC(FakeDataPlaneRPC):
    def __init__(self):
        super().__init__()
        self.ensure_serving_calls = 0

    async def ensure_serving(self, session_id):
        self.ensure_serving_calls += 1


class SessionNotFoundOnFirstRunRPC(FakeDataPlaneRPC):
    def __init__(self):
        super().__init__()
        self.run_calls = 0

    def run(self, requests):
        async def gen():
            first = await requests.__anext__()
            self.run_starts.append(first.start)
            self.run_calls += 1
            if self.run_calls == 1:
                raise RunRpcError(grpc.StatusCode.NOT_FOUND, "session not found")
            yield pb.RunResponse(started=pb.RunStarted(pid=42, user=first.start.user))
            yield pb.RunResponse(
                exit=pb.RunExit(exit_code=0, duration_ms=12, reason="exit")
            )

        return gen()


class StdinDrainRPC(FakeDataPlaneRPC):
    """Drains stdin frames (sent only after the started ack) before exiting."""

    def run(self, requests):
        async def gen():
            first = await requests.__anext__()
            self.run_starts.append(first.start)
            yield pb.RunResponse(started=pb.RunStarted(pid=42, user=first.start.user))
            async for frame in requests:
                kind = frame.WhichOneof("payload")
                self.followups.append(kind)
                if kind == "stdin":
                    self.stdin_data += bytes(frame.stdin)
                if kind == "stdin_close":
                    break
            yield pb.RunResponse(exit=pb.RunExit(exit_code=0, duration_ms=12, reason="exit"))

        return gen()


async def test_async_stdin_delivered_after_started():
    rpc = StdinDrainRPC()
    sandbox = await _sandbox(rpc)
    result = await sandbox.exec("cat", input="hello")
    assert result.ok
    assert rpc.stdin_data == b"hello"
    assert rpc.followups == ["stdin", "stdin_close"]


async def test_async_filesystem_helpers():
    rpc = FakeDataPlaneRPC()
    sandbox = await _sandbox(rpc)

    await sandbox.fs.write_text("/workspace/a.txt", "abc")
    assert rpc.files["/workspace/a.txt"] == b"abc"
    assert await sandbox.fs.read_text("/workspace/a.txt") == "abc"

    chunks = [c async for c in sandbox.fs.read_stream("/workspace/a.txt")]
    assert chunks == [b"a", b"bc"]

    info = await sandbox.fs.stat("/workspace/a.txt")
    assert info.size == 3
    entries = await sandbox.fs.list("/workspace")
    assert entries[0].path == "a.txt"


@pytest.mark.parametrize("chunks,expected", [([b"foo", b"bar"], b"foobar"), ([], b"")])
async def test_async_write_stream_reassembles(chunks, expected):
    rpc = FakeDataPlaneRPC()
    sandbox = await _sandbox(rpc)
    await sandbox.fs.write_stream("/workspace/b.txt", chunks)
    assert rpc.files["/workspace/b.txt"] == expected


@pytest.mark.parametrize("consumed", [["start"], ["start", "data"], ["start", "data", "data"]])
async def test_async_write_stream_fails_when_server_ends_early_with_success(consumed):
    rpc = FakeDataPlaneRPC()
    sandbox = await _sandbox(rpc)
    sent = []

    async def write_file_stream(requests):
        for _ in consumed:
            sent.append(await requests.__anext__())
        await requests.aclose()
        return pb.WriteFileStreamResponse()

    rpc.write_file_stream = write_file_stream

    with pytest.raises(errors.StreamClosedError, match="before all data was sent"):
        await sandbox.fs.write_stream("/workspace/b.txt", [b"foo", b"bar", b"baz"])
    assert [frame.WhichOneof("payload") for frame in sent] == consumed


async def test_async_stat_missing_raises_file_not_found():
    rpc = FakeDataPlaneRPC()
    sandbox = await _sandbox(rpc)
    with pytest.raises(errors.FileNotFoundError):
        await sandbox.fs.stat("/workspace/missing.txt")


async def test_async_exec_carries_disk_stats():
    rpc = FakeDataPlaneRPC()
    rpc.disk_total_bytes = 5 * 1024**3
    rpc.disk_available_bytes = 214 * 1024**2
    rpc.disk_min_available_bytes = 0
    sandbox = await _sandbox(rpc)

    result = await sandbox.exec("npm", "install", "-g", "typescript")

    # npm reports ENOSPC as a warning and still exits 0, so the low-water mark
    # is the only thing that shows the run was defeated by a full disk.
    assert result.exit_code == 0
    assert result.disk is not None
    assert result.disk.total_bytes == 5 * 1024**3
    assert result.disk.available_bytes == 214 * 1024**2
    assert result.disk.exhausted


async def test_async_exec_omits_disk_when_guest_is_silent():
    rpc = FakeDataPlaneRPC()
    sandbox = await _sandbox(rpc)

    result = await sandbox.exec("true")

    assert result.disk is None


class ChunkedOutputDataPlaneRPC(FakeDataPlaneRPC):
    def run(self, requests):
        async def gen():
            first = await requests.__anext__()
            self.run_starts.append(first.start)
            yield pb.RunResponse(started=pb.RunStarted(pid=42))
            yield pb.RunResponse(stdout=b"abcd")
            yield pb.RunResponse(stderr=b"12")
            yield pb.RunResponse(stdout=b"efgh")
            yield pb.RunResponse(stderr=b"34567")
            yield pb.RunResponse(stdout=b"ijkl")
            yield pb.RunResponse(exit=pb.RunExit(exit_code=0, duration_ms=12, reason="exit"))

        return gen()


async def test_async_exec_max_output_bytes_caps_each_stream_and_keeps_reading():
    rpc = ChunkedOutputDataPlaneRPC()
    sandbox = await _sandbox(rpc)

    result = await sandbox.exec("noisy", max_output_bytes=7)

    # Exit arrives after the dropped output, so the stream was read to the end.
    assert result.ok
    assert result.stdout == b"abcdefg"
    assert result.stdout_truncated is True
    assert result.stderr == b"1234567"
    assert result.stderr_truncated is False


@pytest.mark.parametrize("max_output_bytes", [None, 0])
async def test_async_exec_without_output_cap_keeps_everything(max_output_bytes):
    rpc = ChunkedOutputDataPlaneRPC()
    sandbox = await _sandbox(rpc)

    result = await sandbox.exec("noisy", max_output_bytes=max_output_bytes)

    assert result.stdout == b"abcdefghijkl"
    assert result.stderr == b"1234567"
    assert result.stdout_truncated is False
    assert result.stderr_truncated is False


@pytest.mark.parametrize("max_output_bytes", [None, 7])
async def test_async_exec_drops_the_live_output_it_never_reads(monkeypatch, max_output_bytes):
    sandbox = await _sandbox(ChunkedOutputDataPlaneRPC())
    started = []
    start = sandbox.start

    async def capture_start(*args, **kwargs):
        started.append(await start(*args, **kwargs))
        return started[-1]

    monkeypatch.setattr(sandbox, "start", capture_start)

    result = await sandbox.exec("noisy", max_output_bytes=max_output_bytes)

    assert result.stdout.startswith(b"abcdefg")
    assert [chunk async for chunk in started[0].stdout] == []
    assert [chunk async for chunk in started[0].stderr] == []


@pytest.mark.parametrize("max_output_bytes", [-1, 1.5, True])
async def test_async_exec_rejects_invalid_max_output_bytes_before_running(max_output_bytes):
    rpc = ChunkedOutputDataPlaneRPC()
    sandbox = await _sandbox(rpc)

    with pytest.raises(errors.InvalidArgumentError, match="max_output_bytes"):
        await sandbox.exec("noisy", max_output_bytes=max_output_bytes)

    assert rpc.run_starts == []


@pytest.mark.parametrize(
    ("stream_only", "max_bytes", "chunks", "streamed", "retained", "truncated"),
    [
        pytest.param(
            False, 5, [b"abc", b"defg", b"hij"], [b"abc", b"defg", b"hij"], b"abcde", True,
            id="streams-beyond-cap-and-retains-within-cap",
        ),
        pytest.param(
            False, 7, [b"abc", b"defg"], [b"abc", b"defg"], b"abcdefg", False,
            id="exactly-at-cap",
        ),
        pytest.param(
            False, 20, [b"abc", b"", b"defg"], [b"abc", b"defg"], b"abcdefg", False,
            id="under-cap-skips-empty-chunks",
        ),
        pytest.param(
            False, None, [b"abc", b"defg"], [b"abc", b"defg"], b"abcdefg", False,
            id="uncapped",
        ),
        pytest.param(
            True, 3, [b"abcdef", b"ghi"], [b"abcdef", b"ghi"], b"", False,
            id="stream-only-retains-nothing",
        ),
    ],
)
async def test_async_process_stream_streams_every_chunk_and_caps_only_retained_bytes(
    stream_only, max_bytes, chunks, streamed, retained, truncated
):
    from tenki_sandbox.aio.process import AsyncProcessStream

    stream = AsyncProcessStream(stream_only=stream_only, max_bytes=max_bytes)
    for chunk in chunks:
        await stream.push(chunk)
    await stream.close()

    assert [chunk async for chunk in stream] == streamed
    assert stream.read() == retained
    assert stream._truncated is truncated


async def test_async_start_max_output_bytes_streams_every_chunk_and_caps_result():
    rpc = ChunkedOutputDataPlaneRPC()
    sandbox = await _sandbox(rpc)

    proc = await sandbox.start("noisy", max_output_bytes=7)
    await proc.close_stdin()

    assert b"".join([chunk async for chunk in proc.stdout]) == b"abcdefghijkl"
    assert b"".join([chunk async for chunk in proc.stderr]) == b"1234567"
    result = await proc.wait()
    assert result.stdout == b"abcdefg"
    assert result.stdout_truncated is True
    assert result.stderr == b"1234567"
    assert result.stderr_truncated is False


@pytest.mark.parametrize("cap", [True, 1.5, -1])
async def test_async_process_rejects_invalid_output_cap_before_start(cap):
    from tenki_sandbox.aio.process import AsyncProcess

    with pytest.raises(errors.InvalidArgumentError):
        AsyncProcess("session", ["true"], max_output_bytes=cap)
    with pytest.raises(errors.InvalidArgumentError):
        await AsyncProcess.start(None, "session", ["true"], max_output_bytes=cap)
