from __future__ import annotations

import threading

import grpc
import pytest
from _fakes import FakeAsyncDataPlaneRPC as FakeDataPlaneRPC
from _fakes import FakeProcessRPC as FakeRPC
from _parity import PARITY_VECTORS
from hypothesis import given
from hypothesis import strategies as st

from tenki_sandbox import AsyncClient, Client, CommandFailedError, errors
from tenki_sandbox._pb import pb


def test_exec_collects_stdout_stderr_and_check_raises():
    rpc = FakeRPC()
    sandbox = create_test_sandbox(rpc)

    result = sandbox.exec("python3", "-c", "print(1)", check=True)

    assert result.ok
    assert result.stdout_text == "hello\n"
    assert result.stderr_text == "warn\n"
    start = rpc.run_starts[-1]
    assert list(start.cmd) == ["python3", "-c", "print(1)"]
    assert start.stream_stdin is True

    rpc.next_exit_code = 2
    with pytest.raises(CommandFailedError):
        sandbox.exec("false", check=True)


def test_start_passes_cwd_through():
    rpc = FakeRPC()
    sandbox = create_test_sandbox(rpc)

    proc = sandbox.start("python3", "-m", "http.server", cwd="www")
    assert proc.wait().ok
    result = sandbox.exec("ls", cwd="/home/tenki/app")
    assert result.ok

    assert rpc.run_starts[0].cwd == "www"
    assert rpc.run_starts[1].cwd == "/home/tenki/app"


def test_exec_missing_cwd_maps_file_not_found_and_passes_through():
    rpc = CwdErrorRPC(
        {
            "missing": RunRpcError(
                grpc.StatusCode.NOT_FOUND,
                "cwd /home/tenki/missing: no such file or directory",
            )
        }
    )
    sandbox = create_test_sandbox(rpc)

    with pytest.raises(errors.FileNotFoundError):
        sandbox.exec("pwd", cwd="missing")

    assert rpc.run_starts[0].cwd == "missing"


def test_exec_traversal_cwd_passes_through_and_surfaces_error():
    rpc = CwdErrorRPC(
        {
            "../outside": RunRpcError(
                grpc.StatusCode.INVALID_ARGUMENT,
                "cwd ../outside: invalid argument",
            )
        }
    )
    sandbox = create_test_sandbox(rpc)

    with pytest.raises(errors.SandboxError, match="invalid argument"):
        sandbox.exec("pwd", cwd="../outside")

    assert rpc.run_starts[0].cwd == "../outside"


def test_start_exposes_live_output_and_pid():
    rpc = FakeRPC()
    sandbox = create_test_sandbox(rpc)

    proc = sandbox.start("echo", "x")

    assert proc.pid == 42
    assert b"".join(proc.stdout) == b"hello\n"
    assert proc.wait().exit_code == 0


def test_start_retries_transient_stream_establishment_reset():
    rpc = ResetOnFirstRunRPC()
    sandbox = create_test_sandbox(rpc)

    proc = sandbox.start("true")

    assert proc.wait().ok
    assert proc.pid == 42
    assert rpc.run_calls == 2


def test_start_retries_unavailable_while_provisioning():
    rpc = UnavailableOnFirstRunRPC()
    sandbox = create_test_sandbox(rpc)

    assert sandbox.start("true").wait().ok
    assert rpc.run_calls == 2

    rpc = UnavailableOnFirstRunRPC()
    sandbox = create_test_sandbox(rpc)
    sandbox._data_plane_verified = True

    with pytest.raises(errors.SandboxError, match="503"):
        sandbox.start("true").wait()
    assert rpc.run_calls == 1


def test_start_skips_readiness_stat_and_marks_first_response_serving():
    rpc = EnsureServingSpyRPC()
    sandbox = create_test_sandbox(rpc)

    assert sandbox.start("true").wait().ok

    assert rpc.ensure_serving_calls == 0
    assert sandbox._data_plane_verified is True


def test_start_retries_session_not_found_only_while_provisioning():
    rpc = SessionNotFoundOnFirstRunRPC()
    sandbox = create_test_sandbox(rpc)

    assert sandbox.start("true").wait().ok
    assert rpc.run_calls == 2

    rpc = SessionNotFoundOnFirstRunRPC()
    sandbox = create_test_sandbox(rpc)
    sandbox._data_plane_verified = True

    with pytest.raises(errors.SessionNotFoundError):
        sandbox.start("true").wait()
    assert rpc.run_calls == 1


def test_start_does_not_retry_after_first_response():
    rpc = ResetAfterStartedRPC()
    sandbox = create_test_sandbox(rpc)

    proc = sandbox.start("true")

    with pytest.raises(errors.SandboxError, match="ECONNRESET"):
        proc.wait()
    assert rpc.run_calls == 1


def test_stdin_frames_wait_for_started_ack():
    rpc = OrderingRPC()
    sandbox = create_test_sandbox(rpc)

    result = sandbox.exec("cat", input="hello")

    assert result.ok
    assert rpc.followup_before_started is False
    assert rpc.followups == ["stdin", "stdin_close"]


def test_exec_without_input_closes_stdin():
    rpc = CloseStdinRPC()
    sandbox = create_test_sandbox(rpc)

    result = sandbox.exec("cat")

    assert result.ok
    assert rpc.followups == ["stdin_close"]


async def test_exec_max_output_bytes_caps_each_stream_and_keeps_reading(sdk):
    rpc = ChunkedOutputDataPlaneRPC() if sdk.asynchronous else ChunkedOutputRPC()
    sandbox = await _sandbox(rpc) if sdk.asynchronous else create_test_sandbox(rpc)

    result = await sdk.call(sandbox.exec, "noisy", max_output_bytes=7)

    # Exit arrives after the dropped output, so the stream was read to the end.
    assert result.ok
    assert result.stdout == b"abcdefg"
    assert result.stdout_truncated is True
    assert result.stderr == b"1234567"
    assert result.stderr_truncated is False


@pytest.mark.parametrize("max_output_bytes", [None, 0])
async def test_exec_without_output_cap_keeps_everything(sdk, max_output_bytes):
    rpc = ChunkedOutputDataPlaneRPC() if sdk.asynchronous else ChunkedOutputRPC()
    sandbox = await _sandbox(rpc) if sdk.asynchronous else create_test_sandbox(rpc)

    result = await sdk.call(sandbox.exec, "noisy", max_output_bytes=max_output_bytes)

    assert result.stdout == b"abcdefghijkl"
    assert result.stderr == b"1234567"
    assert result.stdout_truncated is False
    assert result.stderr_truncated is False


@pytest.mark.parametrize("max_output_bytes", [None, 7])
def test_exec_drops_the_live_output_it_never_reads(monkeypatch, max_output_bytes):
    sandbox = create_test_sandbox(ChunkedOutputRPC())
    started = []
    start = sandbox.start

    def capture_start(*args, **kwargs):
        started.append(start(*args, **kwargs))
        return started[-1]

    monkeypatch.setattr(sandbox, "start", capture_start)

    result = sandbox.exec("noisy", max_output_bytes=max_output_bytes)

    assert result.stdout.startswith(b"abcdefg")
    assert list(started[0].stdout) == []
    assert list(started[0].stderr) == []


@pytest.mark.parametrize("max_output_bytes", [-1, 1.5, True])
def test_exec_rejects_invalid_max_output_bytes_before_running(max_output_bytes):
    rpc = ChunkedOutputRPC()
    sandbox = create_test_sandbox(rpc)

    with pytest.raises(errors.InvalidArgumentError, match="max_output_bytes"):
        sandbox.exec("noisy", max_output_bytes=max_output_bytes)

    assert rpc.run_starts == []


@pytest.mark.parametrize(
    ("stream_only", "max_bytes", "chunks", "streamed", "retained", "truncated"),
    [
        pytest.param(
            False,
            5,
            [b"abc", b"defg", b"hij"],
            [b"abc", b"defg", b"hij"],
            b"abcde",
            True,
            id="streams-beyond-cap-and-retains-within-cap",
        ),
        pytest.param(
            False,
            7,
            [b"abc", b"defg"],
            [b"abc", b"defg"],
            b"abcdefg",
            False,
            id="exactly-at-cap",
        ),
        pytest.param(
            False,
            20,
            [b"abc", b"", b"defg"],
            [b"abc", b"defg"],
            b"abcdefg",
            False,
            id="under-cap-skips-empty-chunks",
        ),
        pytest.param(
            False,
            None,
            [b"abc", b"defg"],
            [b"abc", b"defg"],
            b"abcdefg",
            False,
            id="uncapped",
        ),
        pytest.param(
            True,
            3,
            [b"abcdef", b"ghi"],
            [b"abcdef", b"ghi"],
            b"",
            False,
            id="stream-only-retains-nothing",
        ),
    ],
)
def test_process_stream_streams_every_chunk_and_caps_only_retained_bytes(
    stream_only, max_bytes, chunks, streamed, retained, truncated
):
    from tenki_sandbox.process import ProcessStream

    stream = ProcessStream(stream_only=stream_only, max_bytes=max_bytes)
    for chunk in chunks:
        stream.push(chunk)
    stream.close()

    assert list(stream) == streamed
    assert stream.read() == retained
    assert stream._truncated is truncated


def test_start_max_output_bytes_streams_every_chunk_and_caps_result():
    rpc = ChunkedOutputRPC()
    sandbox = create_test_sandbox(rpc)

    proc = sandbox.start("noisy", max_output_bytes=7)
    proc.close_stdin()

    assert b"".join(proc.stdout) == b"abcdefghijkl"
    assert b"".join(proc.stderr) == b"1234567"
    result = proc.wait()
    assert result.stdout == b"abcdefg"
    assert result.stdout_truncated is True
    assert result.stderr == b"1234567"
    assert result.stderr_truncated is False


def test_signal_after_close_stdin_still_sends_signal():
    rpc = SignalAfterCloseRPC()
    sandbox = create_test_sandbox(rpc)

    proc = sandbox.start("cat")
    proc.close_stdin()
    proc.signal("TERM")

    assert proc.wait().ok
    assert rpc.followups == ["stdin_close", "signal"]
    assert rpc.signal_value == pb.RunSignal.SIG_TERM
    assert rpc.request_closed_before_signal is False


def test_filesystem_helpers_map_to_rpc():
    rpc = FakeRPC()
    sandbox = create_test_sandbox(rpc)

    sandbox.fs.write_text("/workspace/a.txt", "abc")
    assert rpc.files["/workspace/a.txt"] == b"abc"
    assert sandbox.fs.read_text("/workspace/a.txt") == "abc"
    assert list(sandbox.fs.read_stream("/workspace/a.txt")) == [b"a", b"bc"]

    info = sandbox.fs.stat("/workspace/a.txt")
    assert info.size == 3
    assert sandbox.fs.list("/workspace")[0].path == "a.txt"


@pytest.mark.parametrize("chunks,expected", [([b"foo", b"bar"], b"foobar"), ([], b"")])
async def test_write_stream_reassembles(sdk, chunks, expected):
    rpc = FakeDataPlaneRPC() if sdk.asynchronous else FakeRPC()
    sandbox = await _sandbox(rpc) if sdk.asynchronous else create_test_sandbox(rpc)

    await sdk.call(sandbox.fs.write_stream, "/workspace/b.txt", chunks)

    assert rpc.files["/workspace/b.txt"] == expected


@pytest.mark.parametrize("consumed", [["start"], ["start", "data"], ["start", "data", "data"]])
def test_write_stream_fails_when_server_ends_early_with_success(consumed):
    rpc = FakeRPC()
    sandbox = create_test_sandbox(rpc)
    sent = []

    def write_file_stream(requests):
        sent.extend(next(requests) for _ in consumed)
        requests.close()
        return pb.WriteFileStreamResponse()

    rpc.write_file_stream = write_file_stream

    with pytest.raises(errors.StreamClosedError, match="before all data was sent"):
        sandbox.fs.write_stream("/workspace/b.txt", [b"foo", b"bar", b"baz"])
    assert [frame.WhichOneof("payload") for frame in sent] == consumed


def test_write_stream_early_rpc_error_wins_over_stream_closed():
    rpc = FakeRPC()
    sandbox = create_test_sandbox(rpc)

    def write_file_stream(requests):
        next(requests)
        raise RunRpcError(grpc.StatusCode.UNAVAILABLE, "HTTP status 502")

    rpc.write_file_stream = write_file_stream

    with pytest.raises(errors.SandboxError) as excinfo:
        sandbox.fs.write_stream("/workspace/b.txt", [b"foo", b"bar"])
    assert not isinstance(excinfo.value, errors.StreamClosedError)
    assert "502" in str(excinfo.value)


def test_stat_missing_path_raises_file_not_found():
    rpc = FakeRPC()
    client = Client(rpc=rpc)
    sandbox = client.create(workspace_id="ws-1", wait=False)

    with pytest.raises(errors.FileNotFoundError):
        sandbox.fs.stat("/workspace/missing.txt")


def test_map_rpc_error_classifies_enoent_not_found():
    class FakeRpcError(Exception):
        def code(self):
            class C:
                name = "NOT_FOUND"

            return C()

        def details(self):
            return "open /home/tenki/missing: no such file or directory"

    mapped = errors.map_rpc_error(FakeRpcError())
    assert isinstance(mapped, errors.FileNotFoundError)
    # Handlers written for the builtin must catch the SDK error too.
    import builtins

    assert isinstance(mapped, builtins.FileNotFoundError)
    assert isinstance(mapped, OSError)


def test_preview_urls_and_expose_port_keep_optionals_absent_when_unspecified():
    rpc = FakeRPC()
    client = Client(rpc=rpc)
    sandbox = client.create(workspace_id="ws-1", wait=False)

    preview = client.preview_urls.create("demo")
    assert preview.url == "https://demo.sandbox.tenki.test"
    create_req = rpc.preview_create_requests[-1]
    assert create_req.workspace_id == ""
    assert not create_req.HasField("session_id")
    assert not create_req.HasField("port")

    exposed = sandbox.expose_port(3000, slug="demo")
    assert exposed.url == "https://demo.sandbox.tenki.test"
    assert rpc.expose_requests[-1].slug == "demo"


def test_preview_urls_accept_explicit_service_token_workspace():
    rpc = FakeRPC()
    client = Client(rpc=rpc)

    client.preview_urls.create("demo", workspace_id="  workspace-1  ")

    assert rpc.preview_create_requests[-1].workspace_id == "workspace-1"


def test_preview_url_list_drains_every_page():
    class PreviewListRPC:
        def __init__(self):
            self.requests = []

        def list_preview_urls(self, req):
            self.requests.append(req)
            item = pb.PreviewUrl(id=f"preview-{len(self.requests)}")
            return pb.ListPreviewUrlsResponse(
                preview_urls=[item],
                next_page_token="next" if not req.page_token else "",
            )

    rpc = PreviewListRPC()
    preview_urls = Client(rpc=rpc).preview_urls.list()

    assert [item.id for item in preview_urls] == ["preview-1", "preview-2"]
    assert [req.page_token for req in rpc.requests] == ["", "next"]
    assert all(req.page_size == 100 for req in rpc.requests)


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


class ChunkedOutputRPC(FakeRPC):
    def run(self, requests):
        first = next(requests)
        self.run_starts.append(first.start)
        yield pb.RunResponse(started=pb.RunStarted(pid=42))
        yield pb.RunResponse(stdout=b"abcd")
        yield pb.RunResponse(stderr=b"12")
        yield pb.RunResponse(stdout=b"efgh")
        yield pb.RunResponse(stderr=b"34567")
        yield pb.RunResponse(stdout=b"ijkl")
        yield pb.RunResponse(exit=pb.RunExit(exit_code=0, duration_ms=12, reason="exit"))


class CwdErrorRPC(FakeRPC):
    def __init__(self, errors_by_cwd):
        super().__init__()
        self.errors_by_cwd = errors_by_cwd

    def run(self, requests):
        first = next(requests)
        self.run_starts.append(first.start)
        err = self.errors_by_cwd.get(first.start.cwd)
        if err is not None:
            raise err
        yield from super().run(iter([first]))


class TransientRunError(grpc.RpcError):
    def code(self):
        return grpc.StatusCode.ABORTED

    def details(self):
        return "read ECONNRESET"

    def __str__(self):
        return self.details()


class ResetOnFirstRunRPC(FakeRPC):
    def __init__(self):
        super().__init__()
        self.run_calls = 0

    def run(self, requests):
        first = next(requests)
        self.run_starts.append(first.start)
        self.run_calls += 1
        if self.run_calls == 1:
            raise TransientRunError()
        yield pb.RunResponse(started=pb.RunStarted(pid=42, user=first.start.user))
        yield pb.RunResponse(exit=pb.RunExit(exit_code=0, duration_ms=12, reason="exit"))


class UnavailableOnFirstRunRPC(ResetOnFirstRunRPC):
    def run(self, requests):
        first = next(requests)
        self.run_starts.append(first.start)
        self.run_calls += 1
        if self.run_calls == 1:
            raise RunRpcError(grpc.StatusCode.UNAVAILABLE, "HTTP status 503 Service Unavailable")
        yield pb.RunResponse(started=pb.RunStarted(pid=42, user=first.start.user))
        yield pb.RunResponse(exit=pb.RunExit(exit_code=0, duration_ms=12, reason="exit"))


class ResetAfterStartedRPC(FakeRPC):
    def __init__(self):
        super().__init__()
        self.run_calls = 0

    def run(self, requests):
        first = next(requests)
        self.run_starts.append(first.start)
        self.run_calls += 1
        yield pb.RunResponse(started=pb.RunStarted(pid=42, user=first.start.user))
        raise TransientRunError()


class EnsureServingSpyRPC(FakeRPC):
    def __init__(self):
        super().__init__()
        self.ensure_serving_calls = 0

    def ensure_serving(self, session_id):
        self.ensure_serving_calls += 1


class SessionNotFoundOnFirstRunRPC(FakeRPC):
    def __init__(self):
        super().__init__()
        self.run_calls = 0

    def run(self, requests):
        first = next(requests)
        self.run_starts.append(first.start)
        self.run_calls += 1
        if self.run_calls == 1:
            raise RunRpcError(grpc.StatusCode.NOT_FOUND, "session not found")
        yield pb.RunResponse(started=pb.RunStarted(pid=42, user=first.start.user))
        yield pb.RunResponse(exit=pb.RunExit(exit_code=0, duration_ms=12, reason="exit"))


class OrderingRPC(FakeRPC):
    def __init__(self):
        super().__init__()
        self.followup_before_started = False
        self.followups = []

    def run(self, requests):
        first = next(requests)
        self.run_starts.append(first.start)

        pending = []
        read_next = threading.Thread(target=lambda: pending.append(next(requests)), daemon=True)
        read_next.start()
        read_next.join(0.05)
        self.followup_before_started = bool(pending)

        yield pb.RunResponse(started=pb.RunStarted(pid=42, user=first.start.user))

        read_next.join(1)
        if pending:
            self.followups.append(pending[0].WhichOneof("payload"))
        self.followups.append(next(requests).WhichOneof("payload"))
        yield pb.RunResponse(exit=pb.RunExit(exit_code=0, duration_ms=12, reason="exit"))


class CloseStdinRPC(FakeRPC):
    def __init__(self):
        super().__init__()
        self.followups = []

    def run(self, requests):
        first = next(requests)
        self.run_starts.append(first.start)

        yield pb.RunResponse(started=pb.RunStarted(pid=42, user=first.start.user))

        self.followups.append(next(requests).WhichOneof("payload"))
        yield pb.RunResponse(exit=pb.RunExit(exit_code=0, duration_ms=12, reason="exit"))


class SignalAfterCloseRPC(FakeRPC):
    def __init__(self):
        super().__init__()
        self.followups = []
        self.signal_value = None
        self.request_closed_before_signal = False

    def run(self, requests):
        first = next(requests)
        self.run_starts.append(first.start)

        yield pb.RunResponse(started=pb.RunStarted(pid=42, user=first.start.user))

        self.followups.append(next(requests).WhichOneof("payload"))
        try:
            signal_req = next(requests)
        except StopIteration:
            self.request_closed_before_signal = True
        else:
            self.followups.append(signal_req.WhichOneof("payload"))
            self.signal_value = signal_req.signal.signal

        yield pb.RunResponse(exit=pb.RunExit(exit_code=0, duration_ms=12, reason="exit"))


def create_test_sandbox(rpc):
    sandbox = Client(rpc=rpc).create(workspace_id="ws-1", wait=False)
    sandbox._data_plane_rpc = rpc
    sandbox.fs._rpc = rpc
    return sandbox


def test_list_exposed_ports_carries_wildcard_fields():
    """Listing must report the same wildcard readiness expose_port returned.

    The list path used to rebuild ExposedPort by hand and silently dropped the
    wildcard fields, so the same exposure read back as flat/UNSPECIFIED.
    """
    sandbox = create_test_sandbox(FakeRPC())

    ports = sandbox.list_exposed_ports()

    assert [p.port for p in ports] == [8080, 9090]
    wildcard, flat = ports
    assert wildcard.wildcard is True
    assert wildcard.wildcard_status == "READY"
    assert flat.wildcard is False
    assert flat.wildcard_status == "UNSPECIFIED"


@pytest.mark.parametrize("cap", [True, 1.5, -1])
def test_process_rejects_invalid_output_cap_before_start(cap):
    from tenki_sandbox.process import Process

    with pytest.raises(errors.InvalidArgumentError):
        Process(None, "session", ["true"], max_output_bytes=cap)
    sandbox = create_test_sandbox(FakeRPC())
    with pytest.raises(errors.InvalidArgumentError):
        sandbox.start("true", max_output_bytes=cap)


@pytest.mark.parametrize("case", PARITY_VECTORS["output"])
async def test_output_cap_vectors(sdk, case):
    data = case["text"].encode()
    stream = sdk.stream(max_bytes=case["limit"])
    await sdk.call(stream.push, data)
    await sdk.call(stream.close)
    assert stream.read() == data[: case["kept"]]
    assert stream._truncated == (case["kept"] < len(data))


@given(st.text(), st.integers(1, 7), st.integers(0, 100))
async def test_stream_and_retained_prefix_across_utf8_splits(sdk, text, width, limit):
    data = text.encode()
    stream = sdk.stream(max_bytes=limit)
    for start in range(0, len(data), width):
        await sdk.call(stream.push, data[start : start + width])
    await sdk.call(stream.close)
    live = [part async for part in stream] if sdk.asynchronous else list(stream)
    assert b"".join(live).decode() == text
    assert stream.read() == data[: limit or None]
    assert stream._truncated == (0 < limit < len(data))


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
            "missing": AsyncRunRpcError(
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
            "../outside": AsyncRunRpcError(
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
    rpc = AsyncResetOnFirstRunRPC()
    sandbox = await _sandbox(rpc)

    proc = await sandbox.start("true")

    assert (await proc.wait()).ok
    assert await proc.pid() == 42
    assert rpc.run_calls == 2


async def test_async_start_retries_unavailable_while_provisioning():
    rpc = AsyncUnavailableOnFirstRunRPC()
    sandbox = await _sandbox(rpc)

    proc = await sandbox.start("true")
    assert (await proc.wait()).ok
    assert rpc.run_calls == 2

    rpc = AsyncUnavailableOnFirstRunRPC()
    sandbox = await _sandbox(rpc)
    sandbox._data_plane_verified = True

    proc = await sandbox.start("true")
    with pytest.raises(errors.SandboxError, match="503"):
        await proc.wait()
    assert rpc.run_calls == 1


async def test_async_start_skips_readiness_stat_and_marks_first_response_serving():
    rpc = AsyncEnsureServingSpyRPC()
    sandbox = await _sandbox(rpc)

    proc = await sandbox.start("true")
    assert (await proc.wait()).ok

    assert rpc.ensure_serving_calls == 0
    assert sandbox._data_plane_verified is True


async def test_async_start_retries_session_not_found_only_while_provisioning():
    rpc = AsyncSessionNotFoundOnFirstRunRPC()
    sandbox = await _sandbox(rpc)

    proc = await sandbox.start("true")
    assert (await proc.wait()).ok
    assert rpc.run_calls == 2

    rpc = AsyncSessionNotFoundOnFirstRunRPC()
    sandbox = await _sandbox(rpc)
    sandbox._data_plane_verified = True

    proc = await sandbox.start("true")
    with pytest.raises(errors.SessionNotFoundError):
        await proc.wait()
    assert rpc.run_calls == 1


async def test_async_start_does_not_retry_after_first_response():
    rpc = AsyncResetAfterStartedRPC()
    sandbox = await _sandbox(rpc)

    proc = await sandbox.start("true")

    with pytest.raises(errors.SandboxError, match="ECONNRESET"):
        await proc.wait()
    assert rpc.run_calls == 1


class AsyncTransientRunError(grpc.RpcError):
    def code(self):
        return grpc.StatusCode.ABORTED

    def details(self):
        return "read ECONNRESET"

    def __str__(self):
        return self.details()


class AsyncRunRpcError(grpc.RpcError):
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


class AsyncResetOnFirstRunRPC(FakeDataPlaneRPC):
    def __init__(self):
        super().__init__()
        self.run_calls = 0

    def run(self, requests):
        async def gen():
            first = await requests.__anext__()
            self.run_starts.append(first.start)
            self.run_calls += 1
            if self.run_calls == 1:
                raise AsyncTransientRunError()
            yield pb.RunResponse(started=pb.RunStarted(pid=42, user=first.start.user))
            yield pb.RunResponse(exit=pb.RunExit(exit_code=0, duration_ms=12, reason="exit"))

        return gen()


class AsyncUnavailableOnFirstRunRPC(AsyncResetOnFirstRunRPC):
    def run(self, requests):
        async def gen():
            first = await requests.__anext__()
            self.run_starts.append(first.start)
            self.run_calls += 1
            if self.run_calls == 1:
                raise AsyncRunRpcError(grpc.StatusCode.UNAVAILABLE, "HTTP status 503 Service Unavailable")
            yield pb.RunResponse(started=pb.RunStarted(pid=42, user=first.start.user))
            yield pb.RunResponse(exit=pb.RunExit(exit_code=0, duration_ms=12, reason="exit"))

        return gen()


class AsyncResetAfterStartedRPC(FakeDataPlaneRPC):
    def __init__(self):
        super().__init__()
        self.run_calls = 0

    def run(self, requests):
        async def gen():
            first = await requests.__anext__()
            self.run_starts.append(first.start)
            self.run_calls += 1
            yield pb.RunResponse(started=pb.RunStarted(pid=42, user=first.start.user))
            raise AsyncTransientRunError()

        return gen()


class AsyncEnsureServingSpyRPC(FakeDataPlaneRPC):
    def __init__(self):
        super().__init__()
        self.ensure_serving_calls = 0

    async def ensure_serving(self, session_id):
        self.ensure_serving_calls += 1


class AsyncSessionNotFoundOnFirstRunRPC(FakeDataPlaneRPC):
    def __init__(self):
        super().__init__()
        self.run_calls = 0

    def run(self, requests):
        async def gen():
            first = await requests.__anext__()
            self.run_starts.append(first.start)
            self.run_calls += 1
            if self.run_calls == 1:
                raise AsyncRunRpcError(grpc.StatusCode.NOT_FOUND, "session not found")
            yield pb.RunResponse(started=pb.RunStarted(pid=42, user=first.start.user))
            yield pb.RunResponse(exit=pb.RunExit(exit_code=0, duration_ms=12, reason="exit"))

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
            False,
            5,
            [b"abc", b"defg", b"hij"],
            [b"abc", b"defg", b"hij"],
            b"abcde",
            True,
            id="streams-beyond-cap-and-retains-within-cap",
        ),
        pytest.param(
            False,
            7,
            [b"abc", b"defg"],
            [b"abc", b"defg"],
            b"abcdefg",
            False,
            id="exactly-at-cap",
        ),
        pytest.param(
            False,
            20,
            [b"abc", b"", b"defg"],
            [b"abc", b"defg"],
            b"abcdefg",
            False,
            id="under-cap-skips-empty-chunks",
        ),
        pytest.param(
            False,
            None,
            [b"abc", b"defg"],
            [b"abc", b"defg"],
            b"abcdefg",
            False,
            id="uncapped",
        ),
        pytest.param(
            True,
            3,
            [b"abcdef", b"ghi"],
            [b"abcdef", b"ghi"],
            b"",
            False,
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
