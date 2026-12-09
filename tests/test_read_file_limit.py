from __future__ import annotations

import asyncio
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from types import SimpleNamespace

import grpc
import pytest

from tenki_sandbox import FileTooLargeError
from tenki_sandbox._pb import pb
from tenki_sandbox.aio.data_plane import AsyncGrpcDataPlaneRPC
from tenki_sandbox.aio.fs import AsyncSandboxFS
from tenki_sandbox.data_plane import DataPlaneCredentialManager, GrpcDataPlaneRPC
from tenki_sandbox.errors import QuotaExceededError, SandboxError, map_rpc_error
from tenki_sandbox.fs import SandboxFS, _large_write_target

# Node-agent wire text for a refused unary ReadFile; the Go and TypeScript SDK tests use the same string.
FILE_TOO_LARGE_WIRE_TEXT = (
    "file too large for ReadFile: size_bytes=1100000000 max_bytes=33554432; use ReadFileStream"
)
SESSION_ID = "00000000-0000-0000-0000-000000000001"


class _Code:
    def __init__(self, name: str) -> None:
        self.name = name


class _RpcError(Exception):
    def __init__(self, code: str, details: str) -> None:
        super().__init__(details)
        self._code = _Code(code)
        self._details = details

    def code(self):
        return self._code

    def details(self):
        return self._details


STREAMED_CONTENT = b"streamed above the unary cap"


def _stream_frames():
    yield pb.ReadFileStreamResponse(data=STREAMED_CONTENT[:10])
    yield pb.ReadFileStreamResponse(data=STREAMED_CONTENT[10:], eof=True)


class _RefusingRpc:
    def read_file(self, _req):
        raise _RpcError("RESOURCE_EXHAUSTED", FILE_TOO_LARGE_WIRE_TEXT)

    def read_file_stream(self, _req):
        return _stream_frames()


class _AsyncRefusingRpc:
    async def read_file(self, _req):
        raise _RpcError("RESOURCE_EXHAUSTED", FILE_TOO_LARGE_WIRE_TEXT)

    async def read_file_stream(self, _req):
        for frame in _stream_frames():
            yield frame


def _assert_too_large(err: BaseException) -> None:
    assert isinstance(err, FileTooLargeError)
    assert not isinstance(err, QuotaExceededError)
    assert err.operation == "ReadFile"
    assert err.size_bytes == 1100000000
    assert err.max_bytes == 33554432


def test_map_rpc_error_file_too_large():
    _assert_too_large(map_rpc_error(_RpcError("RESOURCE_EXHAUSTED", FILE_TOO_LARGE_WIRE_TEXT)))


def test_map_rpc_error_file_too_large_for_write():
    mapped = map_rpc_error(
        _RpcError(
            "RESOURCE_EXHAUSTED",
            "file too large for WriteFile: size_bytes=94371840 max_bytes=33554432; use WriteFileStream",
        )
    )
    assert isinstance(mapped, FileTooLargeError)
    assert mapped.operation == "WriteFile"
    assert mapped.size_bytes == 94371840


def test_overlong_size_stays_untyped():
    mapped = map_rpc_error(
        _RpcError(
            "RESOURCE_EXHAUSTED",
            "file too large for ReadFile: size_bytes=12345678901234567890 max_bytes=33554432; use ReadFileStream",
        )
    )
    assert not isinstance(mapped, FileTooLargeError)


def test_other_resource_exhaustion_stays_quota():
    mapped = map_rpc_error(_RpcError("RESOURCE_EXHAUSTED", "workspace quota exceeded"))
    assert isinstance(mapped, QuotaExceededError)
    assert not isinstance(mapped, FileTooLargeError)


def test_read_bytes_above_the_cap_falls_back_to_the_stream():
    assert SandboxFS(_RefusingRpc(), SESSION_ID).read_bytes("big.bin") == STREAMED_CONTENT


async def test_async_read_bytes_above_the_cap_falls_back_to_the_stream():
    async def resolve():
        return _AsyncRefusingRpc()

    assert await AsyncSandboxFS(resolve, SESSION_ID).read_bytes("big.bin") == STREAMED_CONTENT


# The server-side unary cap (backend guestcontract.MaxUnaryFileBytes); grpc-core receives only 4 MiB by default.
UNARY_CAP_BYTES = 32 << 20
OVER_CAP_CONTENT = bytes(range(256)) * ((UNARY_CAP_BYTES + (3 << 20)) // 256)


@contextmanager
def _data_plane(
    content: bytes | None,
    stream_reads: list | None = None,
    size_delta: int = 0,
    replaced: bool = False,
    fail_streams: bool = False,
):
    stream_reads = [] if stream_reads is None else stream_reads
    stats = []

    def stat(_request, _context):
        # A replaced file gets a new mtime on every stat.
        stats.append(None)
        modified = len(stats) if replaced else 1
        size = len(OVER_CAP_CONTENT) if content is None else len(content)
        return pb.SandboxSessionDataPlaneServiceStatResponse(
            response=pb.StatResponse(exists=True, size=size, modified_unix_ns=modified)
        )

    def read_file(_request, context):
        if content is None:
            context.abort(
                grpc.StatusCode.RESOURCE_EXHAUSTED,
                f"file too large for ReadFile: size_bytes={len(OVER_CAP_CONTENT)} max_bytes=33554432; use ReadFileStream",
            )
        return pb.SandboxSessionDataPlaneServiceReadFileResponse(response=pb.ReadFileResponse(content=content))

    def read_file_stream(request, context):
        offset, length = request.request.offset, request.request.length
        end = min(len(OVER_CAP_CONTENT), offset + length) if length else len(OVER_CAP_CONTENT)
        reported = len(OVER_CAP_CONTENT) + (size_delta if length else 0)
        stream_reads.append((offset, length, context.peer()))
        if fail_streams:
            context.abort(grpc.StatusCode.PERMISSION_DENIED, "permission denied")
        for at in range(offset, end, 1 << 20):
            yield pb.SandboxSessionDataPlaneServiceReadFileStreamResponse(
                response=pb.ReadFileStreamResponse(data=OVER_CAP_CONTENT[at : min(end, at + (1 << 20))], total_size=reported)
            )
        yield pb.SandboxSessionDataPlaneServiceReadFileStreamResponse(
            response=pb.ReadFileStreamResponse(eof=True, total_size=reported)
        )

    with ThreadPoolExecutor(max_workers=16) as executor:
        server = grpc.server(executor)
        server.add_generic_rpc_handlers(
            (
                grpc.method_handlers_generic_handler(
                    "tenki.sandbox.v1.SandboxSessionDataPlaneService",
                    {
                        "ReadFile": grpc.unary_unary_rpc_method_handler(
                            read_file,
                            request_deserializer=pb.SandboxSessionDataPlaneServiceReadFileRequest.FromString,
                            response_serializer=pb.SandboxSessionDataPlaneServiceReadFileResponse.SerializeToString,
                        ),
                        "Stat": grpc.unary_unary_rpc_method_handler(
                            stat,
                            request_deserializer=pb.SandboxSessionDataPlaneServiceStatRequest.FromString,
                            response_serializer=pb.SandboxSessionDataPlaneServiceStatResponse.SerializeToString,
                        ),
                        "ReadFileStream": grpc.unary_stream_rpc_method_handler(
                            read_file_stream,
                            request_deserializer=pb.SandboxSessionDataPlaneServiceReadFileStreamRequest.FromString,
                            response_serializer=pb.SandboxSessionDataPlaneServiceReadFileStreamResponse.SerializeToString,
                        ),
                    },
                ),
            )
        )
        port = server.add_insecure_port("127.0.0.1:0")
        server.start()
        endpoint = f"http://127.0.0.1:{port}"
        credentials = DataPlaneCredentialManager(
            SimpleNamespace(id=SESSION_ID), pb.SessionCredential(credential="read-credential"), endpoint
        )
        try:
            yield endpoint, credentials
        finally:
            credentials.stop()
            server.stop(0).wait()


def _sync_read(
    content: bytes | None,
    stream_reads: list | None = None,
    size_delta: int = 0,
    replaced: bool = False,
    fail_streams: bool = False,
) -> bytes:
    with _data_plane(content, stream_reads, size_delta, replaced, fail_streams) as (endpoint, credentials):
        rpc = GrpcDataPlaneRPC(endpoint, credentials, SESSION_ID)
        try:
            return SandboxFS(rpc, SESSION_ID).read_bytes("file.bin")
        finally:
            rpc.close()


async def _async_read(
    content: bytes | None,
    stream_reads: list | None = None,
    size_delta: int = 0,
    replaced: bool = False,
    fail_streams: bool = False,
) -> bytes:
    with _data_plane(content, stream_reads, size_delta, replaced, fail_streams) as (endpoint, credentials):
        rpc = AsyncGrpcDataPlaneRPC(endpoint, credentials, SESSION_ID)

        async def resolve():
            return rpc

        try:
            return await AsyncSandboxFS(resolve, SESSION_ID).read_bytes("file.bin")
        finally:
            await rpc.close()


def test_read_bytes_up_to_the_cap_over_grpc():
    content = b"x" * UNARY_CAP_BYTES
    assert _sync_read(content) == content


async def test_async_read_bytes_up_to_the_cap_over_grpc():
    content = b"x" * UNARY_CAP_BYTES
    assert await _async_read(content) == content


def _assert_parallel_ranges(stream_reads: list) -> None:
    # 35 MiB in parts of at least 8 MiB, each on its own connection.
    assert len(stream_reads) == 5
    assert all(length > 0 for _, length, _ in stream_reads)
    assert len({peer for _, _, peer in stream_reads}) == 5


def test_read_bytes_above_the_cap_over_grpc_reads_ranges_on_separate_connections():
    stream_reads = []
    assert _sync_read(None, stream_reads) == OVER_CAP_CONTENT
    _assert_parallel_ranges(stream_reads)


async def test_async_read_bytes_above_the_cap_over_grpc_reads_ranges_on_separate_connections():
    stream_reads = []
    assert await _async_read(None, stream_reads) == OVER_CAP_CONTENT
    _assert_parallel_ranges(stream_reads)


def test_read_bytes_falls_back_to_one_stream_when_the_file_size_changes():
    stream_reads = []
    assert _sync_read(None, stream_reads, size_delta=1) == OVER_CAP_CONTENT
    assert [entry[:2] for entry in stream_reads].count((0, 0)) == 1


async def test_async_read_bytes_falls_back_to_one_stream_when_the_file_size_changes():
    stream_reads = []
    assert await _async_read(None, stream_reads, size_delta=1) == OVER_CAP_CONTENT
    assert [entry[:2] for entry in stream_reads].count((0, 0)) == 1


@contextmanager
def _write_data_plane(
    received: list, *, parts: str = "assemble", existing_mode: int = 0, fail_whole_file: bool = False, file: dict | None = None
):
    """A data plane that assembles parallel parts like the guest (parts="assemble"), ignores the upload fields after
    advertising them ("ignore"), refuses them like an old guest ("refuse"), or neither advertises nor understands them
    like a server that predates parallel writes ("legacy"); "fail" drops every part, "never_commit" and
    "commit_every" misreport commits, and "unreachable" fails every stat. fail_whole_file fails every stream that is not a part,
    file["content"] tracks what the target holds and file["parts_sent"] how many streams carried an upload id."""
    upload = {"buf": None, "received": 0}
    upload_lock = threading.Lock()
    file = file if file is not None else {}

    def stat(_request, context):
        if parts == "unreachable":
            context.abort(grpc.StatusCode.UNAVAILABLE, "connection reset by peer")
        return pb.SandboxSessionDataPlaneServiceStatResponse(
            response=pb.StatResponse(
                exists=existing_mode != 0, mode=existing_mode, supports_parallel_file_writes=parts != "legacy"
            )
        )

    def write_file(request, _context):
        received.append(len(request.request.content))
        return pb.SandboxSessionDataPlaneServiceWriteFileResponse(
            response=pb.WriteFileResponse(size_bytes=len(request.request.content))
        )

    def write_file_stream(request_iterator, context):
        start, frames = None, []
        for frame in request_iterator:
            if frame.frame.WhichOneof("payload") == "start":
                start = frame.frame.start
            else:
                frames.append(frame.frame.data)
        data = b"".join(frames)
        if start.upload_id:
            with upload_lock:
                file["parts_sent"] = file.get("parts_sent", 0) + 1
        if start.upload_id and parts == "fail":
            context.abort(grpc.StatusCode.UNAVAILABLE, "connection reset by peer")
        if start.upload_id and parts == "refuse":
            context.abort(
                grpc.StatusCode.FAILED_PRECONDITION,
                "this sandbox's guest agent does not support parallel file writes; create the sandbox again from a current image",
            )
        if fail_whole_file and not start.upload_id:
            context.abort(grpc.StatusCode.UNAVAILABLE, "connection reset by peer")
        if not start.upload_id or parts in ("ignore", "legacy"):
            file["content"] = data
            received.append(("stream", len(data), max(len(f) for f in frames), oct(start.mode), context.peer()))
            return pb.SandboxSessionDataPlaneServiceWriteFileStreamResponse(
                response=pb.WriteFileStreamResponse(bytes_written=len(data))
            )
        with upload_lock:
            if upload["buf"] is None:
                upload["buf"] = bytearray(start.total_size)
            upload["buf"][start.offset : start.offset + len(data)] = data
            upload["received"] += len(data)
            committed = upload["received"] == start.total_size
            if parts in ("never_commit", "commit_every"):
                committed = parts == "commit_every"
            received.append(("part", start.offset, len(data), oct(start.mode), context.peer()))
            if committed and parts == "assemble":
                file["content"] = bytes(upload["buf"])
                received.append(("committed", bytes(upload["buf"])))
        return pb.SandboxSessionDataPlaneServiceWriteFileStreamResponse(
            response=pb.WriteFileStreamResponse(bytes_written=len(data), upload_id=start.upload_id, committed=committed)
        )

    with ThreadPoolExecutor(max_workers=16) as executor:
        server = grpc.server(executor, options=[("grpc.max_receive_message_length", 64 << 20)])
        server.add_generic_rpc_handlers(
            (
                grpc.method_handlers_generic_handler(
                    "tenki.sandbox.v1.SandboxSessionDataPlaneService",
                    {
                        "Stat": grpc.unary_unary_rpc_method_handler(
                            stat,
                            request_deserializer=pb.SandboxSessionDataPlaneServiceStatRequest.FromString,
                            response_serializer=pb.SandboxSessionDataPlaneServiceStatResponse.SerializeToString,
                        ),
                        "WriteFile": grpc.unary_unary_rpc_method_handler(
                            write_file,
                            request_deserializer=pb.SandboxSessionDataPlaneServiceWriteFileRequest.FromString,
                            response_serializer=pb.SandboxSessionDataPlaneServiceWriteFileResponse.SerializeToString,
                        ),
                        "WriteFileStream": grpc.stream_unary_rpc_method_handler(
                            write_file_stream,
                            request_deserializer=pb.SandboxSessionDataPlaneServiceWriteFileStreamRequest.FromString,
                            response_serializer=pb.SandboxSessionDataPlaneServiceWriteFileStreamResponse.SerializeToString,
                        ),
                    },
                ),
            )
        )
        port = server.add_insecure_port("127.0.0.1:0")
        server.start()
        endpoint = f"http://127.0.0.1:{port}"
        credentials = DataPlaneCredentialManager(
            SimpleNamespace(id=SESSION_ID), pb.SessionCredential(credential="write-credential"), endpoint
        )
        try:
            yield endpoint, credentials
        finally:
            credentials.stop()
            server.stop(0).wait()


def test_write_bytes_up_to_the_cap_over_grpc():
    received = []
    with _write_data_plane(received) as (endpoint, credentials):
        rpc = GrpcDataPlaneRPC(endpoint, credentials, SESSION_ID)
        try:
            SandboxFS(rpc, SESSION_ID).write_bytes("cap.bin", b"x" * UNARY_CAP_BYTES)
        finally:
            rpc.close()
    assert received == [UNARY_CAP_BYTES]


async def test_async_write_bytes_up_to_the_cap_over_grpc():
    received = []
    with _write_data_plane(received) as (endpoint, credentials):
        rpc = AsyncGrpcDataPlaneRPC(endpoint, credentials, SESSION_ID)

        async def resolve():
            return rpc

        try:
            await AsyncSandboxFS(resolve, SESSION_ID).write_bytes("cap.bin", b"x" * UNARY_CAP_BYTES)
        finally:
            await rpc.close()
    assert received == [UNARY_CAP_BYTES]


def _sync_write(
    received: list, parts: str = "assemble", writes: int = 1, existing_mode: int = 0, **plane
) -> None:
    with _write_data_plane(received, parts=parts, existing_mode=existing_mode, **plane) as (endpoint, credentials):
        rpc = GrpcDataPlaneRPC(endpoint, credentials, SESSION_ID)
        try:
            fs = SandboxFS(rpc, SESSION_ID)
            for _ in range(writes):
                fs.write_bytes("big.bin", OVER_CAP_CONTENT)
        finally:
            rpc.close()


async def _async_write(
    received: list, parts: str = "assemble", writes: int = 1, existing_mode: int = 0, **plane
) -> None:
    with _write_data_plane(received, parts=parts, existing_mode=existing_mode, **plane) as (endpoint, credentials):
        rpc = AsyncGrpcDataPlaneRPC(endpoint, credentials, SESSION_ID)

        async def resolve():
            return rpc

        try:
            fs = AsyncSandboxFS(resolve, SESSION_ID)
            for _ in range(writes):
                await fs.write_bytes("big.bin", OVER_CAP_CONTENT)
        finally:
            await rpc.close()


def _assert_parallel_parts(received: list) -> None:
    parts = [entry for entry in received if entry[0] == "part"]
    # 35 MiB in parts of at least 8 MiB, each on its own connection.
    assert len(parts) == 5
    assert len({peer for *_, peer in parts}) == 5
    assert received[-1] == ("committed", OVER_CAP_CONTENT)


def test_write_bytes_above_the_cap_over_grpc_writes_parallel_parts():
    received = []
    _sync_write(received)
    _assert_parallel_parts(received)


async def test_async_write_bytes_above_the_cap_over_grpc_writes_parallel_parts():
    received = []
    await _async_write(received)
    _assert_parallel_parts(received)


@pytest.mark.parametrize(
    ("stat", "want"),
    [
        pytest.param(
            pb.StatResponse(exists=False, supports_parallel_file_writes=True),
            (0o644, True),
            id="When_the_file_is_missing_then_should_use_0644_and_the_advertised_support",
        ),
        pytest.param(
            pb.StatResponse(exists=True, is_dir=True, mode=0o755, supports_parallel_file_writes=True),
            (0o644, True),
            id="When_the_path_is_a_directory_then_should_use_0644",
        ),
        pytest.param(
            pb.StatResponse(exists=True, mode=(1 << 23) | 0o750, supports_parallel_file_writes=True),
            (0o750, True),
            id="When_the_file_exists_then_should_keep_its_permission_bits",
        ),
        pytest.param(
            pb.StatResponse(exists=True, mode=0o600),
            (0o600, False),
            id="When_the_server_predates_parallel_writes_then_should_report_no_support",
        ),
    ],
)
def test_large_write_target(stat, want):
    assert _large_write_target(stat) == want


_PREVIOUS_CONTENT = b"previous content"
_PARALLEL_GATE_CASES = [
    pytest.param("assemble", False, None, 5, OVER_CAP_CONTENT, id="When_the_server_advertises_parallel_writes_then_should_write_parts"),
    pytest.param(
        "legacy", False, None, 0, OVER_CAP_CONTENT,
        id="When_the_server_predates_parallel_writes_then_should_write_one_stream_without_sending_parts",
    ),
    pytest.param(
        "fail", False, None, None, OVER_CAP_CONTENT,
        id="When_a_part_fails_then_should_rewrite_the_whole_file_in_one_stream",
    ),
    pytest.param(
        "never_commit", False, None, 5, OVER_CAP_CONTENT,
        id="When_no_part_commits_the_upload_then_should_rewrite_the_whole_file_in_one_stream",
    ),
    pytest.param(
        "commit_every", False, "did not commit the parallel write exactly once", 5, _PREVIOUS_CONTENT,
        id="When_several_parts_report_a_commit_then_should_return_error",
    ),
    pytest.param(
        "unreachable", False, "connection reset by peer", 0, _PREVIOUS_CONTENT,
        id="When_the_stat_fails_then_should_return_error_without_writing",
    ),
    pytest.param(
        "legacy", True, "connection reset by peer", 0, _PREVIOUS_CONTENT,
        id="When_the_single_stream_fails_on_a_server_that_predates_parallel_writes_then_should_keep_the_previous_content",
    ),
]


@pytest.mark.parametrize(("parts", "fail_whole_file", "want_error", "want_parts", "want_file"), _PARALLEL_GATE_CASES)
def test_write_bytes_above_the_cap(parts, fail_whole_file, want_error, want_parts, want_file):
    received, file = [], {"content": _PREVIOUS_CONTENT}
    if want_error:
        with pytest.raises(SandboxError, match=want_error):
            _sync_write(received, parts=parts, existing_mode=0o644, fail_whole_file=fail_whole_file, file=file)
    else:
        _sync_write(received, parts=parts, existing_mode=0o644, fail_whole_file=fail_whole_file, file=file)
    if want_parts is not None:
        assert file.get("parts_sent", 0) == want_parts
    assert file["content"] == want_file


@pytest.mark.parametrize(("parts", "fail_whole_file", "want_error", "want_parts", "want_file"), _PARALLEL_GATE_CASES)
async def test_async_write_bytes_above_the_cap(parts, fail_whole_file, want_error, want_parts, want_file):
    received, file = [], {"content": _PREVIOUS_CONTENT}
    if want_error:
        with pytest.raises(SandboxError, match=want_error):
            await _async_write(received, parts=parts, existing_mode=0o644, fail_whole_file=fail_whole_file, file=file)
    else:
        await _async_write(received, parts=parts, existing_mode=0o644, fail_whole_file=fail_whole_file, file=file)
    if want_parts is not None:
        assert file.get("parts_sent", 0) == want_parts
    assert file["content"] == want_file


@pytest.mark.parametrize("parts", ["ignore", "refuse"])
def test_write_bytes_rewrites_the_whole_file_when_parallel_writes_are_unavailable(parts):
    received = []
    _sync_write(received, parts=parts, writes=2)
    whole = [entry for entry in received if entry[0] == "stream" and entry[1] == len(OVER_CAP_CONTENT)]
    assert len(whole) == 2  # the fallback rewrite, then the second write skips the parallel attempt
    assert received[-1][0] == "stream"


@pytest.mark.parametrize("parts", ["ignore", "refuse"])
async def test_async_write_bytes_rewrites_the_whole_file_when_parallel_writes_are_unavailable(parts):
    received = []
    await _async_write(received, parts=parts, writes=2)
    whole = [entry for entry in received if entry[0] == "stream" and entry[1] == len(OVER_CAP_CONTENT)]
    assert len(whole) == 2
    assert received[-1][0] == "stream"


# Go's os.ModeSetuid bit as the guest reports it.
_MODE_SETUID = 1 << 23


def _written_modes(received: list) -> set:
    return {entry[-2] for entry in received if entry[0] in ("part", "stream")}


@pytest.mark.parametrize("parts", ["assemble", "refuse"])
@pytest.mark.parametrize(("existing_mode", "want"), [(0, 0o644), (0o600, 0o600), (_MODE_SETUID | 0o750, 0o750)])
def test_write_bytes_above_the_cap_keeps_an_existing_files_mode(parts, existing_mode, want):
    received = []
    _sync_write(received, parts=parts, existing_mode=existing_mode)
    assert _written_modes(received) == {oct(want)}


@pytest.mark.parametrize("parts", ["assemble", "refuse"])
@pytest.mark.parametrize(("existing_mode", "want"), [(0, 0o644), (0o600, 0o600), (_MODE_SETUID | 0o750, 0o750)])
async def test_async_write_bytes_above_the_cap_keeps_an_existing_files_mode(parts, existing_mode, want):
    received = []
    await _async_write(received, parts=parts, existing_mode=existing_mode)
    assert _written_modes(received) == {oct(want)}


class _LaneRpc:
    """A lane whose ranged read fails at once, or streams frames until told to stop."""

    def __init__(self, size: int, fail: bool) -> None:
        self.size = size
        self.fail = fail
        self.frames = 0

    def read_file_stream(self, _req):
        if self.fail:
            raise _RpcError("UNAVAILABLE", "connection reset by peer")
        while True:
            self.frames += 1
            yield pb.ReadFileStreamResponse(data=b"x", total_size=self.size)


class _ParallelRpc(_RefusingRpc):
    def __init__(self, size: int) -> None:
        self.size = size
        self.lane_rpcs = [_LaneRpc(size, fail=i == 1) for i in range(8)]

    def read_file(self, _req):
        raise _RpcError(
            "RESOURCE_EXHAUSTED",
            f"file too large for ReadFile: size_bytes={self.size} max_bytes=33554432; use ReadFileStream",
        )

    def lanes(self, count):
        return self.lane_rpcs[:count]

    def stat(self, _req):
        return pb.StatResponse(exists=True, size=self.size, modified_unix_ns=1)


def test_read_bytes_stops_sibling_ranges_and_streams_when_one_fails():
    rpc = _ParallelRpc(64 << 20)
    assert SandboxFS(rpc, SESSION_ID).read_bytes("big.bin") == STREAMED_CONTENT
    # Without the stop signal each sibling would read its whole 8 MiB range, one byte per frame.
    assert any(lane.frames for lane in rpc.lane_rpcs)
    assert all(lane.frames < 8 << 20 for lane in rpc.lane_rpcs)


class _AsyncLaneRpc(_LaneRpc):
    async def read_file_stream(self, _req):
        if self.fail:
            raise _RpcError("UNAVAILABLE", "connection reset by peer")
        while True:
            self.frames += 1
            yield pb.ReadFileStreamResponse(data=b"x", total_size=self.size)
            await asyncio.sleep(0)


class _AsyncParallelRpc(_AsyncRefusingRpc):
    def __init__(self, size: int) -> None:
        self.size = size
        self.lane_rpcs = [_AsyncLaneRpc(size, fail=i == 1) for i in range(8)]

    async def read_file(self, _req):
        raise _RpcError(
            "RESOURCE_EXHAUSTED",
            f"file too large for ReadFile: size_bytes={self.size} max_bytes=33554432; use ReadFileStream",
        )

    def lanes(self, count):
        return self.lane_rpcs[:count]

    async def stat(self, _req):
        return pb.StatResponse(exists=True, size=self.size, modified_unix_ns=1)


async def test_async_read_bytes_cancellation_skips_the_stream_fallback():
    whole_file_reads = []

    class _Rpc(_AsyncParallelRpc):
        async def read_file_stream(self, req):
            whole_file_reads.append(req)
            async for frame in super().read_file_stream(req):
                yield frame

    rpc = _Rpc(64 << 20)
    for lane in rpc.lane_rpcs:
        lane.fail = False

    async def resolve():
        return rpc

    task = asyncio.ensure_future(AsyncSandboxFS(resolve, SESSION_ID).read_bytes("big.bin"))

    async def lanes_streaming():
        while not any(lane.frames for lane in rpc.lane_rpcs):
            await asyncio.sleep(0)

    await asyncio.wait_for(lanes_streaming(), timeout=5)
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
    assert whole_file_reads == []


async def test_async_read_bytes_stops_sibling_ranges_and_streams_when_one_fails():
    rpc = _AsyncParallelRpc(64 << 20)

    async def resolve():
        return rpc

    assert await AsyncSandboxFS(resolve, SESSION_ID).read_bytes("big.bin") == STREAMED_CONTENT
    assert any(lane.frames for lane in rpc.lane_rpcs)
    assert all(lane.frames < 8 << 20 for lane in rpc.lane_rpcs)


@pytest.mark.parametrize("size", [0, (1 << 30) + 1])
def test_read_bytes_streams_when_the_reported_size_is_zero_or_implausible(size):
    rpc = _ParallelRpc(size)
    assert SandboxFS(rpc, SESSION_ID).read_bytes("big.bin") == STREAMED_CONTENT
    assert all(lane.frames == 0 for lane in rpc.lane_rpcs)


def test_lanes_after_close_returns_only_the_shared_rpc():
    credentials = DataPlaneCredentialManager(
        SimpleNamespace(id=SESSION_ID), pb.SessionCredential(credential="c"), "http://127.0.0.1:1"
    )
    rpc = GrpcDataPlaneRPC("http://127.0.0.1:1", credentials, SESSION_ID)
    rpc.close()
    try:
        assert rpc.lanes(8) == [rpc]
    finally:
        credentials.stop()


async def test_async_lanes_after_close_returns_only_the_shared_rpc():
    credentials = DataPlaneCredentialManager(
        SimpleNamespace(id=SESSION_ID), pb.SessionCredential(credential="c"), "http://127.0.0.1:1"
    )
    rpc = AsyncGrpcDataPlaneRPC("http://127.0.0.1:1", credentials, SESSION_ID)
    await rpc.close()
    try:
        assert rpc.lanes(8) == [rpc]
    finally:
        credentials.stop()


class _AsyncCancelledWriteLane:
    def __init__(self, rpc, hang: bool) -> None:
        self._rpc = rpc
        self._hang = hang

    async def write_file_stream(self, requests):
        self._rpc.parts_sent += 1
        try:
            if self._hang:
                await asyncio.Event().wait()
            raise asyncio.CancelledError()
        finally:
            for _ in range(3):
                await asyncio.sleep(0)
            self._rpc.parts_done += 1


class _AsyncCancelledWriteRpc:
    def __init__(self, hang: bool) -> None:
        self.hang = hang
        self.parts_sent = 0
        self.parts_done = 0
        self.whole_file_writes = 0

    async def stat(self, _req):
        return pb.StatResponse(exists=False, supports_parallel_file_writes=True)

    def lanes(self, count):
        return [_AsyncCancelledWriteLane(self, self.hang) for _ in range(count)]

    async def write_file_stream(self, requests):
        sent = 0
        async for request in requests:
            if request.WhichOneof("payload") == "data":
                sent += len(request.data)
        self.whole_file_writes += 1
        return pb.WriteFileStreamResponse(bytes_written=sent)


@pytest.mark.parametrize(
    "cancel_caller, want_whole_file_writes",
    [
        pytest.param(False, 1, id="When_its_lanes_are_cancelled_then_should_rewrite_the_whole_file_in_one_stream"),
        pytest.param(True, 0, id="When_the_caller_cancels_during_the_parts_then_should_raise_without_a_fallback"),
    ],
)
async def test_async_write_bytes_lane_cancellation(cancel_caller, want_whole_file_writes):
    rpc = _AsyncCancelledWriteRpc(hang=cancel_caller)

    async def resolve():
        return rpc

    task = asyncio.ensure_future(AsyncSandboxFS(resolve, SESSION_ID).write_bytes("big.bin", OVER_CAP_CONTENT))
    if cancel_caller:

        async def parts_sent():
            while rpc.parts_sent < 5:
                await asyncio.sleep(0)

        await asyncio.wait_for(parts_sent(), timeout=5)
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
    else:
        await task
    assert rpc.parts_sent == 5
    assert rpc.parts_done == 5
    assert rpc.whole_file_writes == want_whole_file_writes


class _WriteLane:
    """A lane whose part fails at once, or consumes one 1 MiB frame every 50 ms."""

    def __init__(self, fail: bool) -> None:
        self.fail = fail
        self.frames = 0

    def write_file_stream(self, requests):
        if self.fail:
            raise _RpcError("UNAVAILABLE", "connection reset by peer")
        for request in requests:
            if request.WhichOneof("payload") == "data":
                self.frames += 1
                time.sleep(0.05)
        return pb.WriteFileStreamResponse(bytes_written=0)


class _ParallelWriteRpc:
    def __init__(self) -> None:
        self.lane_rpcs = [_WriteLane(fail=i == 1) for i in range(8)]
        self.whole_file_writes = 0

    def write_file_stream(self, requests):
        sent = sum(len(request.data) for request in requests if request.WhichOneof("payload") == "data")
        self.whole_file_writes += 1
        return pb.WriteFileStreamResponse(bytes_written=sent)

    def stat(self, _req):
        return pb.StatResponse(exists=False, supports_parallel_file_writes=True)

    def lanes(self, count):
        return self.lane_rpcs[:count]


def test_write_bytes_stops_sibling_parts_and_rewrites_the_whole_file_when_one_fails():
    rpc = _ParallelWriteRpc()
    SandboxFS(rpc, SESSION_ID).write_bytes("big.bin", OVER_CAP_CONTENT)
    assert rpc.whole_file_writes == 1
    # 35 MiB in five parts is seven 1 MiB frames each; stopped siblings send far fewer.
    assert all(lane.frames < 7 for lane in rpc.lane_rpcs)


async def test_async_lane_first_used_after_close_takes_no_channel():
    credentials = DataPlaneCredentialManager(
        SimpleNamespace(id=SESSION_ID), pb.SessionCredential(credential="c"), "http://127.0.0.1:1"
    )
    rpc = AsyncGrpcDataPlaneRPC("http://127.0.0.1:1", credentials, SESSION_ID)
    try:
        lane = rpc.lanes(2)[1]
        await rpc.close()
        with pytest.raises(RuntimeError, match="lane is closed"):
            lane._ensure_stub()
        assert lane._release_channel is None
    finally:
        credentials.stop()


def test_read_bytes_falls_back_to_one_stream_when_the_file_is_replaced_during_the_read():
    stream_reads = []
    assert _sync_read(None, stream_reads, replaced=True) == OVER_CAP_CONTENT
    assert [length for _, length, _ in stream_reads[-1:]] == [0]
    assert any(length for _, length, _ in stream_reads)


async def test_async_read_bytes_falls_back_to_one_stream_when_the_file_is_replaced_during_the_read():
    stream_reads = []
    assert await _async_read(None, stream_reads, replaced=True) == OVER_CAP_CONTENT
    assert [length for _, length, _ in stream_reads[-1:]] == [0]
    assert any(length for _, length, _ in stream_reads)


def test_read_bytes_raises_the_stream_error_when_the_fallback_also_fails():
    stream_reads = []
    with pytest.raises(SandboxError, match="permission denied"):
        _sync_read(None, stream_reads, fail_streams=True)
    assert any(length for _, length, _ in stream_reads)
    assert [length for _, length, _ in stream_reads].count(0) == 1


async def test_async_read_bytes_raises_the_stream_error_when_the_fallback_also_fails():
    stream_reads = []
    with pytest.raises(SandboxError, match="permission denied"):
        await _async_read(None, stream_reads, fail_streams=True)
    assert any(length for _, length, _ in stream_reads)
    assert [length for _, length, _ in stream_reads].count(0) == 1
