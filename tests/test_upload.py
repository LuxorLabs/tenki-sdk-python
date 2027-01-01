from __future__ import annotations

import asyncio
import threading
import time
from concurrent.futures import Future
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace
from unittest.mock import Mock

import pytest
from _fakes import FakeRPCError, session

from tenki_sandbox import (
    AsyncSandbox,
    Client,
    IncompleteWriteError,
    InvalidStateError,
    PermissionDeniedError,
    Sandbox,
    SandboxError,
    SandboxInfo,
    UnavailableError,
    UploadSessionExpiredError,
    UploadStalledError,
)
from tenki_sandbox._pb import pb
from tenki_sandbox._upload import PART_BYTES, STREAM_PART_BUFFERS, STREAM_PART_BYTES, retry_delay
from tenki_sandbox.data_plane import DataPlaneCredentialManager, GrpcDataPlaneRPC

IDLE_TIMEOUT = 0.05
SOURCE_PAUSE = 10 * IDLE_TIMEOUT
NETWORK_STALL = 10 * IDLE_TIMEOUT


def test_retry_delay_outlasts_a_grpc_reconnect():
    for attempt, base in enumerate([0.5, 1, 2, 4, 5, 5]):
        assert all(base <= retry_delay(attempt) <= base * 1.5 for _ in range(50))


@pytest.fixture(autouse=True)
def immediate_retries(monkeypatch):
    for module in ("fs", "aio.fs"):
        monkeypatch.setattr(f"tenki_sandbox.{module}.retry_delay", lambda attempt: 0)


class Clock:
    def __init__(self):
        self.now = 0.0
        self.reads = 0
        self.changed = threading.Condition()

    def monotonic(self):
        with self.changed:
            self.reads += 1
            self.changed.notify_all()
            return self.now

    def advance(self, seconds):
        with self.changed:
            self.now += seconds
            return self.reads

    def wait_for_read(self, seen):
        with self.changed:
            assert self.changed.wait_for(lambda: self.reads > seen, 10)


@pytest.fixture
def clock(monkeypatch):
    clock = Clock()
    monkeypatch.setattr("tenki_sandbox._upload.time", clock)
    return clock


class UploadRPC:
    def __init__(self):
        self.clock = None
        self.accept_delay = 0
        self.stall_after_frames = 0
        self.calls = []
        self.stat_response = pb.StatResponse(
            exists=True, mode=0o750, supports_parallel_file_writes=True, supports_resumable_file_writes=True,
        )
        self.latest = session()
        self.refreshes = 0
        self.refresh_error = None
        self.failures = {}
        self.write_file_delay = 0
        self.ack_delay = 0
        self.overlap = 0
        self.most_waiting = 0
        self.waiting = threading.Condition()
        self.commits = {}
        self.stall = threading.Event()
        self.stall.set()
        self.started = threading.Event()
        self.finished = threading.Event()
        self.lock = threading.Lock()

    def holds(self, start):
        return self.overlap and start.offset and not start.finish_upload

    def count_waiting(self):
        self.most_waiting = min(self.most_waiting + 1, self.overlap)

    def lanes(self, count):
        return [self] * min(count, 2)

    def stat(self, req):
        if isinstance(self.stat_response, Exception):
            raise self.stat_response
        return self.stat_response

    def write_file(self, req):
        if self.write_file_delay:
            self.wait_on_clock(self.write_file_delay)
            return pb.WriteFileResponse(size_bytes=len(req.content))
        raise self.failures[0][0]

    def wait_on_clock(self, seconds):
        self.clock.wait_for_read(self.clock.advance(seconds))

    def accept(self, frames, frame):
        frames.append(frame)
        return len(frames) == self.stall_after_frames

    def begin_stall(self):
        self.started.set()
        if not self.stall.is_set() and self.clock:
            self.clock.advance(NETWORK_STALL)

    def get_session(self, req):
        self.refreshes += 1
        if self.refresh_error:
            raise self.refresh_error
        return pb.GetSessionResponse(session=self.latest)

    def acknowledge(self, frames):
        start = frames[0].start
        data = b"".join(frame.data for frame in frames[1:])
        assert all(len(frame.data) <= 1 << 20 for frame in frames[1:])
        with self.lock:
            self.calls.append((start, data))
            failures = self.failures.get(start.offset)
            if failures:
                raise failures.pop(0)
            committed = start.finish_upload or bool(start.total_size and start.offset + len(data) == start.total_size)
            return pb.WriteFileStreamResponse(
                bytes_written=len(data), upload_id=start.upload_id, committed=self.commits.get(start.offset, committed),
            )

    def write_file_stream(self, requests):
        frames = []
        for frame in requests:
            if self.accept_delay:
                self.wait_on_clock(self.accept_delay)
            if self.accept(frames, frame):
                break
        self.begin_stall()
        try:
            self.stall.wait()
            if self.ack_delay:
                self.wait_on_clock(self.ack_delay)
            if self.holds(frames[0].start):
                with self.waiting:
                    self.count_waiting()
                    self.waiting.notify_all()
                    assert self.waiting.wait_for(lambda: self.most_waiting == self.overlap, 10)
            return self.acknowledge(frames)
        finally:
            self.finished.set()


class AsyncUploadRPC(UploadRPC):
    async def stat(self, req):
        return super().stat(req)

    async def write_file(self, req):
        return await asyncio.to_thread(super().write_file, req)

    async def get_session(self, req):
        return super().get_session(req)

    async def write_file_stream(self, requests):
        frames = []
        async for frame in requests:
            if self.accept_delay:
                await asyncio.to_thread(self.wait_on_clock, self.accept_delay)
            if self.accept(frames, frame):
                break
        self.begin_stall()
        try:
            if not self.stall.is_set():
                await asyncio.Event().wait()
            if self.ack_delay:
                await asyncio.to_thread(self.wait_on_clock, self.ack_delay)
            if self.holds(frames[0].start):
                self.count_waiting()
                while self.most_waiting < self.overlap:
                    await asyncio.sleep(0)
            return self.acknowledge(frames)
        finally:
            self.finished.set()


def bind_data_plane(sandbox, rpc):
    sandbox._data_plane_rpc = rpc
    sandbox._data_plane_verified = True
    return sandbox


def upload_fs(sdk, info=None, **options):
    rpc = AsyncUploadRPC() if sdk.asynchronous else UploadRPC()
    cls = AsyncSandbox if sdk.asynchronous else Sandbox
    sandbox = cls(sdk.client(rpc=rpc, **options), info or SandboxInfo(id="session-1"))
    return rpc, bind_data_plane(sandbox, rpc).fs


async def test_retries_only_lost_part_and_finish_ack(sdk, tmp_path):
    rpc, fs = upload_fs(sdk)
    rpc.failures[0] = [FakeRPCError("INTERNAL", "Received RST_STREAM with error code 2")]
    rpc.failures[STREAM_PART_BYTES] = [FakeRPCError("UNAVAILABLE")]
    file = tmp_path / "payload"
    file.write_bytes(b"x" * STREAM_PART_BYTES + b"end")
    await sdk.call(fs.upload, file, "dst", chunk_bytes=STREAM_PART_BYTES + 3)

    assert [data for _, data in rpc.calls] == [b"x" * STREAM_PART_BYTES, b"x" * STREAM_PART_BYTES, b"end", b"end"]
    starts = [start for start, _ in rpc.calls]
    assert starts[0] == starts[1] and starts[2] == starts[3]
    assert [s.offset for s in starts] == [0, 0, STREAM_PART_BYTES, STREAM_PART_BYTES]
    assert all(s.resumable and s.truncate and s.total_size == 0 for s in starts)
    assert starts[0].upload_id and len({s.upload_id for s in starts}) == 1
    assert [s.finish_upload for s in starts] == [False, False, True, True]
    await sdk.call(fs.write_stream, "dst", [])
    empty, data = rpc.calls[-1]
    assert empty.upload_id != starts[0].upload_id and empty.finish_upload and empty.offset == 0 and not data


@pytest.mark.parametrize("retries", [0, 2])
async def test_transient_failure_exhausts_configured_retries(sdk, retries):
    rpc, fs = upload_fs(sdk, upload_retries=retries)
    rpc.failures[0] = [FakeRPCError("UNAVAILABLE") for _ in range(5)]
    with pytest.raises(UnavailableError):
        await sdk.call(fs.write_stream, "dst", [b"file"])
    assert len(rpc.calls) == retries + 1
    assert all(call == rpc.calls[0] for call in rpc.calls)


@pytest.mark.parametrize("content, reported", [(b"file", False), (b"x" * STREAM_PART_BYTES, True)])
async def test_invalid_commit_is_terminal(sdk, content, reported):
    rpc, fs = upload_fs(sdk)
    rpc.commits[0] = reported
    with pytest.raises(IncompleteWriteError):
        await sdk.call(fs.write_stream, "dst", [content])
    assert len(rpc.calls) == 1


@pytest.mark.parametrize("refused", [None, 2 * STREAM_PART_BYTES])
async def test_stream_overlaps_parts_and_finishes_last(sdk, refused):
    rpc, fs = upload_fs(sdk)
    rpc.overlap = STREAM_PART_BUFFERS - 1
    content = b"0123456789abcdef" * ((STREAM_PART_BUFFERS + 2) * STREAM_PART_BYTES // 16) + b"end"
    if refused:
        rpc.failures[refused] = [FakeRPCError("PERMISSION_DENIED")]
        with pytest.raises(PermissionDeniedError):
            await sdk.call(fs.write_stream, "dst", [content])
        assert not any(start.finish_upload for start, _ in rpc.calls)
        return
    await sdk.call(fs.write_stream, "dst", [content])
    assert rpc.most_waiting == rpc.overlap
    assert [start.finish_upload for start, _ in rpc.calls] == [False] * (STREAM_PART_BUFFERS + 2) + [True]
    assert [start.create_upload for start, _ in rpc.calls if start.offset == 0 or start.finish_upload] == [True, False]
    parts = sorted(rpc.calls, key=lambda call: call[0].offset)
    assert b"".join(data for _, data in parts) == content


@pytest.mark.parametrize("code, message", [
    ("INTERNAL", "Internal error from Core"),
    ("RESOURCE_EXHAUSTED", "stream terminated by RST_STREAM with error code: REFUSED_STREAM"),
])
async def test_write_on_a_dropped_connection_is_retried(sdk, code, message):
    rpc, fs = upload_fs(sdk)
    rpc.failures[0] = [FakeRPCError(code, message)]
    await sdk.call(fs.write_stream, "dst", [b"file"])
    assert len(rpc.calls) == 2


@pytest.mark.parametrize("code", ["PERMISSION_DENIED", "DATA_LOSS"])
async def test_non_transport_failure_is_terminal(sdk, code):
    rpc, fs = upload_fs(sdk)
    rpc.failures[0] = [FakeRPCError(code, "denied goaway/image")]
    with pytest.raises(SandboxError):
        await sdk.call(fs.write_stream, "dst", [b"file"])
    assert len(rpc.calls) == 1


async def test_upload_stat_retries_transient_failures_before_writing(sdk):
    rpc, fs = upload_fs(sdk, upload_retries=2)
    rpc.stat = sdk.mock(side_effect=[FakeRPCError("UNAVAILABLE"), FakeRPCError("DEADLINE_EXCEEDED"), rpc.stat_response])
    await sdk.call(fs.write_stream, "dst", [b"file"])
    assert rpc.stat.call_count == 3
    assert [start.resumable for start, _ in rpc.calls] == [True]


@pytest.mark.parametrize("code, retries, attempts, error", [
    ("UNAVAILABLE", 0, 1, UnavailableError),
    ("UNAVAILABLE", 1, 2, UnavailableError),
    ("PERMISSION_DENIED", 2, 1, PermissionDeniedError),
])
async def test_upload_stat_terminal_failure_prevents_writes(sdk, code, retries, attempts, error):
    rpc, fs = upload_fs(sdk, upload_retries=retries)
    rpc.stat = sdk.mock(side_effect=FakeRPCError(code))
    with pytest.raises(error):
        await sdk.call(fs.write_stream, "dst", [b"file"])
    assert rpc.stat.call_count == attempts
    assert not rpc.calls


@pytest.mark.parametrize("operation", ["unary", "stream", "append"])
async def test_readiness_wait_does_not_consume_idle_timeout(sdk, monkeypatch, operation):
    rpc, fs = upload_fs(sdk, upload_idle_timeout=1)
    now = 0

    def resolve(**_):
        nonlocal now
        now += 2
        return rpc

    monkeypatch.setattr("tenki_sandbox._upload.time", SimpleNamespace(monotonic=lambda: now))
    fs._sandbox._ensure_data_plane = sdk.mock(side_effect=resolve)
    if operation == "unary":
        rpc.write_file = sdk.mock(return_value=pb.WriteFileResponse(size_bytes=4))
        await sdk.call(fs.write_bytes, "dst", b"file")
        assert rpc.write_file.call_count == 1
    else:
        await sdk.call(fs.write_stream, "dst", [b"file"], truncate=operation != "append")
        assert rpc.calls[0][1] == b"file"


async def test_parallel_upload_fails_when_one_part_exhausts_its_retries(sdk):
    rpc, fs = upload_fs(sdk, upload_retries=1)
    rpc.failures[0] = [FakeRPCError("UNAVAILABLE"), FakeRPCError("UNAVAILABLE")]
    with pytest.raises(UnavailableError):
        await sdk.call(fs.write_bytes, "dst", b"x" * (4 * PART_BYTES + 1))
    assert [start.offset for start, _ in rpc.calls].count(0) == 2


async def test_parallel_upload_retries_only_the_failed_aligned_range(sdk):
    rpc, fs = upload_fs(sdk)
    data = b"x" * (4 * PART_BYTES) + b"end"
    part_bytes = -(-len(data) // 6)  # three rounds over two lanes
    rpc.failures[part_bytes] = [FakeRPCError("UNAVAILABLE")]
    await sdk.call(fs.write_bytes, "dst", data)
    calls = sorted(rpc.calls, key=lambda item: item[0].offset)
    assert [s.offset // part_bytes for s, _ in calls] == [0, 1, 1, 2, 3, 4, 5]
    assert calls[1][1] == calls[2][1]
    for start, chunk in calls:
        assert start.resumable and start.upload_id == calls[0][0].upload_id
        assert start.total_size == len(data) and not start.finish_upload
        assert start.mode == 0o750 and start.offset % part_bytes == 0
        assert chunk == data[start.offset : start.offset + part_bytes]


async def test_parallel_upload_part_failure_is_raised_without_single_stream_rewrite(sdk):
    rpc, fs = upload_fs(sdk)
    rpc.failures[0] = [FakeRPCError("PERMISSION_DENIED")]
    with pytest.raises(PermissionDeniedError):
        await sdk.call(fs.write_bytes, "dst", b"x" * (4 * PART_BYTES + 1))
    assert all(start.resumable and start.upload_id == rpc.calls[0][0].upload_id for start, _ in rpc.calls)


def test_sync_grpc_upload_stall_cancels_inflight_future():
    info = SandboxInfo(id="session-1")
    credentials = DataPlaneCredentialManager(info)
    rpc = GrpcDataPlaneRPC("http://127.0.0.1:1", credentials, info.id)
    pending = Future()
    rpc._stub.WriteFileStream = Mock()
    rpc._stub.WriteFileStream.future.return_value = pending
    sandbox = bind_data_plane(Sandbox(Client(rpc=rpc, upload_idle_timeout=0.05), info), rpc)
    try:
        with pytest.raises(UploadStalledError):
            sandbox.fs.write_stream("dst", [b"file"], truncate=False)
        rpc._stub.WriteFileStream.future.assert_called_once()
        assert pending.cancelled()
    finally:
        rpc.close()
        credentials.stop()


@pytest.mark.parametrize("legacy", [True, False])
async def test_stall_while_awaiting_response_ends_the_call(sdk, clock, legacy):
    rpc, fs = upload_fs(sdk, upload_idle_timeout=IDLE_TIMEOUT)
    rpc.clock = clock
    rpc.stat_response.supports_resumable_file_writes = not legacy
    rpc.stall.clear()
    try:
        with pytest.raises(UploadStalledError):
            await sdk.call(fs.write_stream, "dst", [b"file"])
        assert rpc.started.is_set()
        if sdk.asynchronous:
            assert rpc.finished.is_set()
    finally:
        rpc.stall.set()


@pytest.mark.parametrize("asynchronous_source", [False, True])
@pytest.mark.parametrize("legacy", [True, False])
async def test_source_pause_does_not_consume_idle_timeout(sdk, clock, legacy, asynchronous_source):
    if asynchronous_source and not sdk.asynchronous:
        return
    rpc, fs = upload_fs(sdk, upload_idle_timeout=IDLE_TIMEOUT)
    rpc.stat_response.supports_resumable_file_writes = not legacy

    def source():
        yield b"first"
        clock.advance(SOURCE_PAUSE)
        yield b"last"

    async def async_source():
        for chunk in source():
            yield chunk

    await sdk.call(fs.write_stream, "dst", async_source() if asynchronous_source else source())
    assert [(start.resumable, data) for start, data in rpc.calls] == [(not legacy, b"firstlast")]


@pytest.mark.parametrize("legacy", [True, False])
async def test_source_failing_after_long_pause_raises_its_error_without_commit(sdk, clock, legacy):
    rpc, fs = upload_fs(sdk, upload_idle_timeout=IDLE_TIMEOUT)
    rpc.stat_response.supports_resumable_file_writes = not legacy

    def source():
        yield b"first"
        clock.advance(SOURCE_PAUSE)
        raise RuntimeError("source broke")

    with pytest.raises(SandboxError, match="source broke"):
        await sdk.call(fs.write_stream, "dst", source())
    assert not rpc.calls


async def test_stalled_part_ends_the_call_while_source_is_paused(sdk, clock):
    rpc, fs = upload_fs(sdk, upload_idle_timeout=IDLE_TIMEOUT)
    rpc.clock = clock
    rpc.stall.clear()
    rpc.stall_after_frames = 2
    release = threading.Event()

    def source():
        yield b"x" * STREAM_PART_BYTES
        release.wait()
        yield b"end"

    try:
        with pytest.raises(UploadStalledError):
            await sdk.call(fs.write_stream, "dst", source())
        assert rpc.started.is_set() and not rpc.calls
    finally:
        release.set()
        rpc.stall.set()


async def test_slow_progress_outlives_idle_timeout(sdk):
    rpc, fs = upload_fs(sdk, upload_idle_timeout=0.1)

    def source():
        for _ in range(5):
            time.sleep(0.03)
            yield b"data"

    await sdk.call(fs.write_stream, "dst", source())
    assert rpc.calls[0][1] == b"data" * 5


async def test_each_sent_frame_restarts_idle_timeout(sdk, clock):
    rpc, fs = upload_fs(sdk, upload_idle_timeout=IDLE_TIMEOUT)
    rpc.stat_response.supports_resumable_file_writes = False
    rpc.clock = clock
    rpc.accept_delay = IDLE_TIMEOUT * 0.6
    await sdk.call(fs.write_stream, "dst", [b"data"] * 5)
    assert rpc.calls[0][1] == b"data" * 5


async def test_frame_send_slower_than_idle_timeout_stalls(sdk, clock):
    rpc, fs = upload_fs(sdk, upload_idle_timeout=IDLE_TIMEOUT)
    rpc.stat_response.supports_resumable_file_writes = False
    rpc.clock = clock
    rpc.accept_delay = IDLE_TIMEOUT * 1.5
    with pytest.raises(UploadStalledError):
        await sdk.call(fs.write_stream, "dst", [b"data"] * 5)


async def test_async_cancellation_stops_pulling_sync_source(sdk):
    if not sdk.asynchronous:
        return
    rpc, fs = upload_fs(sdk)
    started, release, returned = threading.Event(), threading.Event(), threading.Event()
    reads = []

    def source():
        for i in range(8):
            reads.append(i)
            started.set()
            release.wait(2)
            returned.set()
            yield b"bytes"

    task = asyncio.create_task(fs.write_stream("dst", source()))
    assert await asyncio.to_thread(started.wait, 2)
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
    release.set()
    assert await asyncio.to_thread(returned.wait, 2)
    assert reads == [0] and not rpc.calls


async def test_cancelled_caller_stops_upload(sdk):
    if not sdk.asynchronous:
        return
    rpc, fs = upload_fs(sdk)
    rpc.stall.clear()
    task = asyncio.create_task(fs.write_stream("dst", [b"data"]))
    assert await asyncio.to_thread(rpc.started.wait, 2)
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
    assert rpc.finished.is_set() and not rpc.calls


@pytest.mark.parametrize("legacy", [True, False])
async def test_cancelled_caller_wins_over_source_error(sdk, legacy):
    if not sdk.asynchronous:
        return
    rpc, fs = upload_fs(sdk)
    rpc.stat_response.supports_resumable_file_writes = not legacy
    waiting = asyncio.Event()

    async def source():
        yield b"data"
        waiting.set()
        try:
            await asyncio.Event().wait()
        finally:
            raise RuntimeError("source cleanup failed")

    task = asyncio.create_task(fs.write_stream("dst", source()))
    await waiting.wait()
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
    assert not rpc.calls


@pytest.mark.parametrize("latest", ["expired", "gone", "extended", "running", "sticky", "unreachable"])
async def test_elapsed_timeout_refreshes_before_classifying_transport_failure(sdk, latest):
    now = datetime.now(timezone.utc)
    past = now - timedelta(minutes=1)
    rpc, fs = upload_fs(sdk, SandboxInfo(id="session-1", timeout_at=past), upload_retries=0)
    rpc.latest.state = pb.SESSION_STATE_RUNNING if latest == "running" else pb.SESSION_STATE_PAUSED
    rpc.latest.sticky = latest == "sticky"
    rpc.latest.timeout_at.FromDatetime(now + timedelta(minutes=1) if latest == "extended" else past)
    rpc.refresh_error = {"gone": FakeRPCError("NOT_FOUND"), "unreachable": FakeRPCError("UNAVAILABLE")}.get(latest)
    rpc.failures[0] = [FakeRPCError("UNAVAILABLE")]
    with pytest.raises(UploadSessionExpiredError if latest in ("expired", "gone") else UnavailableError):
        await sdk.call(fs.write_stream, "dst", [b"data"])
    assert rpc.refreshes == 1


@pytest.mark.parametrize("error", [
    FakeRPCError("UNIMPLEMENTED"),
    FakeRPCError("NOT_FOUND", "no such file or directory"),
    FakeRPCError("PERMISSION_DENIED", "path_escape: no such file or directory"),
    FakeRPCError("PERMISSION_DENIED", "path_escape: lstat /work/nested: no such file or directory"),
])
async def test_missing_parent_allows_legacy_creation(sdk, error):
    rpc, fs = upload_fs(sdk)
    rpc.stat_response = error
    await sdk.call(fs.write_stream, "nested/file", [b"file"])
    assert len(rpc.calls) == 1 and not rpc.calls[0][0].upload_id


@pytest.mark.parametrize("bad", [0, -1, 0.0009, float("inf"), float("nan"), False, 2147483.648])
def test_upload_timeout_validation(sdk, bad):
    with pytest.raises(ValueError, match="upload_idle_timeout"):
        sdk.client(rpc=object(), upload_idle_timeout=bad)


@pytest.mark.parametrize("bad", [-1, 1.5, True, 11])
def test_upload_retries_validation(sdk, bad):
    with pytest.raises(ValueError, match="upload_retries"):
        sdk.client(rpc=object(), upload_retries=bad)



@pytest.mark.parametrize("suffix, sticky, error", [
    ("", False, UploadSessionExpiredError),
    (": claim abc", False, UploadSessionExpiredError),
    (": claim abc", True, InvalidStateError),
    (" for a different reason", False, InvalidStateError),
])
async def test_node_timeout_fence_is_explicit_expiry(sdk, suffix, sticky, error):
    rpc, fs = upload_fs(sdk, SandboxInfo(id="session-1", sticky=sticky))
    rpc.failures[0] = [FakeRPCError("FAILED_PRECONDITION", "session is fenced for timeout teardown" + suffix)]
    with pytest.raises(error):
        await sdk.call(fs.write_stream, "dst", [b"data"])
    assert rpc.refreshes == 0 and len(rpc.calls) == 1


async def test_session_not_found_after_deadline_refreshes_on_unary_write(sdk):
    rpc, fs = upload_fs(sdk, SandboxInfo(id="session-1", timeout_at=datetime.now(timezone.utc)))
    rpc.latest.state = pb.SESSION_STATE_PAUSED
    rpc.failures[0] = [FakeRPCError("NOT_FOUND", "session not found")]
    with pytest.raises(UploadSessionExpiredError):
        await sdk.call(fs.write_bytes, "dst", b"data")
    assert rpc.refreshes == 1


@pytest.mark.parametrize("legacy", [True, False])
async def test_source_error_is_preserved_on_expired_handle(sdk, legacy):
    rpc, fs = upload_fs(sdk, SandboxInfo(id="session-1", timeout_at=datetime.now(timezone.utc)))
    rpc.stat_response.supports_resumable_file_writes = not legacy
    rpc.latest.state = pb.SESSION_STATE_PAUSED

    def source():
        yield b"first"
        raise UnavailableError("upstream unavailable")

    with pytest.raises(UnavailableError, match="upstream unavailable"):
        await sdk.call(fs.write_stream, "dst", source())
    assert not rpc.refreshes and not rpc.calls


async def test_invalid_async_chunk_does_not_commit_a_prefix(sdk):
    if not sdk.asynchronous:
        return
    rpc, fs = upload_fs(sdk)

    async def source():
        yield b"first"
        yield None
        yield b"last"

    with pytest.raises(SandboxError):
        await fs.write_stream("dst", source())
    assert not rpc.calls


async def test_streamed_part_gets_time_to_drain(sdk, clock):
    rpc, fs = upload_fs(sdk, upload_idle_timeout=0.1)
    rpc.clock = clock
    rpc.ack_delay = 0.3
    await sdk.call(fs.write_stream, "large", [b"x" * (16 << 10)])
    with pytest.raises(UploadStalledError):
        await sdk.call(fs.write_stream, "small", [b"x"])


async def test_unary_write_gets_time_for_its_size(sdk, clock):
    rpc, fs = upload_fs(sdk, upload_idle_timeout=0.1)
    rpc.clock = clock
    rpc.write_file_delay = 0.3
    await sdk.call(fs.write_bytes, "large", b"x" * (16 << 10))
    with pytest.raises(UploadStalledError):
        await sdk.call(fs.write_bytes, "small", b"x")


def test_failed_sync_stream_stops_its_requests_and_source():
    info = SandboxInfo(id="session-1")
    credentials = DataPlaneCredentialManager(info)
    rpc = GrpcDataPlaneRPC("http://127.0.0.1:1", credentials, info.id)
    calls = []
    pulled = []
    lock = threading.Lock()
    stat = pb.SandboxSessionDataPlaneServiceStatResponse(response=pb.StatResponse(supports_resumable_file_writes=True))
    rpc._stub.Stat = Mock()
    rpc._stub.Stat.future.return_value = Future()
    rpc._stub.Stat.future.return_value.set_result(stat)

    def start(*args, **kwargs):
        with lock:
            calls.append(Future())
            if len(calls) == 3:
                calls[1].set_exception(FakeRPCError("PERMISSION_DENIED"))
            return calls[-1]

    def source():
        for i in range(50):
            pulled.append(i)
            yield b"x" * STREAM_PART_BYTES

    rpc.lanes = lambda count: [rpc]
    rpc._stub.WriteFileStream = Mock()
    rpc._stub.WriteFileStream.future.side_effect = start
    try:
        with pytest.raises(PermissionDeniedError):
            bind_data_plane(Sandbox(Client(rpc=rpc), info), rpc).fs.write_stream("dst", source())
        deadline = time.monotonic() + 10
        while not all(call.done() for call in calls) and time.monotonic() < deadline:
            time.sleep(0.01)
        assert all(call.done() for call in calls)
        assert all(call.cancelled() for call in calls if call is not calls[1])
        assert len(pulled) < 50
    finally:
        rpc.close()
        credentials.stop()


def test_failed_sync_parallel_write_stops_the_other_parts():
    info = SandboxInfo(id="session-1")
    credentials = DataPlaneCredentialManager(info)
    rpc = GrpcDataPlaneRPC("http://127.0.0.1:1", credentials, info.id)
    calls = []
    lock = threading.Lock()
    stat = pb.SandboxSessionDataPlaneServiceStatResponse(response=pb.StatResponse(supports_resumable_file_writes=True))
    rpc._stub.Stat = Mock()
    rpc._stub.Stat.future.return_value = Future()
    rpc._stub.Stat.future.return_value.set_result(stat)

    def start(*args, **kwargs):
        with lock:
            calls.append(Future())
            if len(calls) == 4:
                calls[0].set_exception(FakeRPCError("PERMISSION_DENIED"))
            return calls[-1]

    rpc.lanes = lambda count: [rpc, rpc]
    rpc._stub.WriteFileStream = Mock()
    rpc._stub.WriteFileStream.future.side_effect = start
    try:
        with pytest.raises(PermissionDeniedError):
            bind_data_plane(Sandbox(Client(rpc=rpc), info), rpc).fs.write_bytes("dst", bytes(6 * PART_BYTES))
        assert len(calls) == 4
        assert all(call.cancelled() for call in calls[1:])
    finally:
        rpc.close()
        credentials.stop()
