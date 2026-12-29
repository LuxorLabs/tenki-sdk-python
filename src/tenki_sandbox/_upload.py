from __future__ import annotations

import asyncio
import random
import threading
import time
from concurrent.futures import Future
from concurrent.futures import TimeoutError as FutureTimeoutError
from dataclasses import dataclass
from datetime import datetime, timezone

import grpc

from ._pb import pb
from .constants import DEFAULT_UPLOAD_IDLE_TIMEOUT, DEFAULT_UPLOAD_RETRIES
from .errors import (
    CommandTimeoutError,
    FileNotFoundError,
    IncompleteWriteError,
    InvalidArgumentError,
    PermissionDeniedError,
    SessionNotFoundError,
    UnavailableError,
    UploadSessionExpiredError,
    UploadStalledError,
    map_rpc_error,
)

# Maximum acknowledged part on the wire.
PART_BYTES = 8 << 20
# A stream sends small parts so that each of its connections always has another part queued.
STREAM_PART_BYTES = 4 << 20
STREAM_LANES = 3
# Bounds the parts one stream holds: the one being filled and the ones being sent.
STREAM_PART_BUFFERS = 8
# The transport reports no progress on bytes it has buffered, so the deadline adds their time at this rate.
MIN_BYTES_PER_SECOND = 64 << 10


@dataclass(frozen=True)
class UploadOptions:
    """``idle_timeout`` limits time without progress while data is sent or the sandbox is awaited.

    Time spent waiting for the caller's next bytes does not count.
    """

    idle_timeout: float = DEFAULT_UPLOAD_IDLE_TIMEOUT
    retries: int = DEFAULT_UPLOAD_RETRIES

    def __post_init__(self):
        if type(self.idle_timeout) not in (float, int) or not 0.001 <= self.idle_timeout <= (2**31 - 1) / 1000:
            raise InvalidArgumentError("upload_idle_timeout must be between 0.001 and 2147483.647 seconds")
        if type(self.retries) is not int or not 0 <= self.retries <= 10:
            raise InvalidArgumentError("upload_retries must be an integer between 0 and 10")


class UploadProgress:
    def __init__(self, options: UploadOptions, *, refresh: bool = False, shared: UploadProgress | None = None):
        self.timeout = options.idle_timeout
        # Progress on any request of the same upload keeps the others from stalling.
        self.shared = shared
        # Set on the shared one when the sandbox holds at least one part.
        self.acknowledged = False
        self.running = set()
        self.stopped = False
        if refresh:
            from .sandbox import _WAIT_POLL_ATTEMPT_TIMEOUT

            self.timeout = min(self.timeout, _WAIT_POLL_ATTEMPT_TIMEOUT)
        self.caller_cancelled = False
        # Set while the upload waits only for the caller's next bytes, which the timer does not count.
        self.paused = False
        self.advance()

    def advance(self, unacked: int = 0):
        self.allowed = self.timeout + unacked / MIN_BYTES_PER_SECOND
        self.deadline = time.monotonic() + self.allowed
        if self.shared is not None:
            self.shared.advance()

    def pause(self):
        self.paused = True

    def resume(self):
        """Restart a full idle timeout once the caller's bytes arrive."""
        self.advance()
        self.paused = False

    def remaining(self) -> float:
        if self.paused:
            return self.timeout
        deadline = max(self.deadline, self.shared.deadline) if self.shared is not None else self.deadline
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            raise UploadStalledError(f"upload stalled for {self.allowed:g}s without progress")
        return remaining

    def stop(self):
        """Cancel the requests that share this progress and refuse new ones."""
        self.stopped = True
        for future in list(self.running):
            future.cancel()

    def wait(self, future):
        if self.shared is not None:
            self.shared.running.add(future)
            if self.shared.stopped:
                future.cancel()
        try:
            while True:
                remaining = self.remaining()
                try:
                    return future.result(timeout=remaining)
                except (grpc.FutureTimeoutError, FutureTimeoutError):
                    if future.done():
                        return future.result()
        finally:
            future.cancel()
            if self.shared is not None:
                self.shared.running.discard(future)

    async def wait_async(self, awaitable):
        task = asyncio.ensure_future(awaitable)
        try:
            while not task.done():
                await asyncio.wait([task], timeout=self.remaining())
        except asyncio.CancelledError:
            self.caller_cancelled = True
            raise
        finally:
            if not task.done():
                task.cancel()
                await asyncio.gather(task, return_exceptions=True)
        return task.result()

    def call(self, method, request):
        if getattr(method, "_accepts_upload_progress", False) is True:
            return method(request, _upload_progress=self)
        return self.wait(submit_blocking(method, request))


def submit_blocking(fn, *args):
    # A user iterator or custom transport can block forever and cannot be forcibly interrupted.
    future = Future()

    def run():
        if not future.set_running_or_notify_cancel():
            return
        try:
            future.set_result(fn(*args))
        except BaseException as err:
            future.set_exception(err)

    threading.Thread(target=run, daemon=True).start()
    return future


def stat_fallback(err):
    from .sandbox import _wait_error_chain, _wait_error_code

    mapped = map_rpc_error(err)
    message = str(mapped)
    missing_parent = (
        "path_escape: no such file or directory" in message
        or "path_escape: lstat " in message and message.endswith(": no such file or directory")
    )
    if (
        isinstance(mapped, FileNotFoundError)
        or isinstance(mapped, PermissionDeniedError) and missing_parent
        or _wait_error_code(_wait_error_chain(err)) == "UNIMPLEMENTED"
    ):
        return pb.StatResponse()
    if mapped is err:
        raise err
    raise mapped from err


def retry_delay(attempt: int) -> float:
    """Outlasts a brief reconnect: 0.5 s, doubling up to 5 s, plus up to half again as jitter."""
    return min(0.5 * 2**attempt, 5) * (1 + random.random() / 2)


def retryable(err):
    from .sandbox import _is_transient_wait_error, _wait_error_chain, _wait_error_code

    if isinstance(err, (IncompleteWriteError, UploadStalledError)):
        return False
    code = _wait_error_code(_wait_error_chain(err))
    if code is None:
        return isinstance(err, (UnavailableError, CommandTimeoutError))
    if code in {"UNAVAILABLE", "DEADLINE_EXCEEDED"}:
        return True
    # grpc.aio reports a write on a dropped connection this way.
    if code == "INTERNAL" and "internal error from core" in str(err).lower():
        return True
    if code == "INVALID_ARGUMENT" and "protocol error" not in str(err).lower():
        return False
    return code in {
        "INTERNAL", "ABORTED", "UNKNOWN", "CANCELLED", "INVALID_ARGUMENT", "RESOURCE_EXHAUSTED",
    } and _is_transient_wait_error(err)


def elapsed(info) -> bool:
    return not info.sticky and info.timeout_at is not None and info.timeout_at <= datetime.now(timezone.utc)


def should_refresh_expiry(sandbox, err):
    from .sandbox import _wait_error_chain, _wait_error_code

    if sandbox is None or sandbox.info.sticky:
        return False
    code = _wait_error_code(_wait_error_chain(err))
    fence = "session is fenced for timeout teardown"
    mapped = map_rpc_error(err)
    message = str(mapped)
    if code == "FAILED_PRECONDITION" and (message == fence or message.startswith(fence + ": claim ")):
        raise UploadSessionExpiredError(f"sandbox {sandbox.id} expired during upload") from err
    return elapsed(sandbox.info) and (
        isinstance(mapped, (SessionNotFoundError, UploadStalledError))
        or retryable(err)
        or code == "CANCELLED"
    )


def raise_if_expired(sandbox, err, latest):
    if not elapsed(sandbox.info):
        return
    if latest is not None:
        if latest.sticky or latest.state == "RUNNING" or (latest.timeout_at and not elapsed(latest)):
            return
    raise UploadSessionExpiredError(
        f"sandbox {sandbox.id} reached its lifetime during upload. Resume it or extend its lifetime before retrying."
    ) from err


class SourceError(Exception):
    """Keep exceptions from user iterators out of transport error classification."""

    def __init__(self, error):
        self.error = error


def check_part_ack(start, response):
    if response.upload_id != start.upload_id:
        raise IncompleteWriteError(f"write incomplete: {start.path}: unexpected upload ID")
    if not start.total_size and response.committed != start.finish_upload:
        raise IncompleteWriteError(f"write incomplete: {start.path}: unexpected upload commit")


class PartBuffer:
    """Coalesce small source chunks and split large ones without retaining the whole file."""

    def __init__(self):
        self.pending = bytearray()

    def feed(self, chunk):
        if isinstance(chunk, str):
            chunk = chunk.encode()
        view = memoryview(chunk)
        while view:
            take = min(len(view), STREAM_PART_BYTES - len(self.pending))
            self.pending.extend(view[:take])
            view = view[take:]
            if len(self.pending) == STREAM_PART_BYTES:
                yield self.pending
                self.pending = bytearray()


def source_chunks(chunks, progress):
    """Yield the caller's chunks with the idle timer paused while each one is awaited."""
    iterator = iter(chunks)
    end = object()
    while True:
        progress.pause()
        try:
            chunk = next(iterator, end)
        finally:
            progress.resume()
        if chunk is end:
            return
        yield chunk


async def source_chunks_async(chunks, progress):
    """Async counterpart of ``source_chunks``."""
    iterator = aiter(chunks)
    end = object()
    while True:
        progress.pause()
        try:
            chunk = await anext(iterator, end)
        finally:
            progress.resume()
        if chunk is end:
            return
        yield chunk


def buffered_parts(chunks, stopped: threading.Event | None = None):
    buffer = PartBuffer()
    try:
        for chunk in chunks:
            if stopped is not None and stopped.is_set():
                return
            yield from buffer.feed(chunk)
        if buffer.pending:
            yield buffer.pending
    except Exception as err:
        raise SourceError(err) from err
