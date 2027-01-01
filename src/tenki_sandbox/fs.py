from __future__ import annotations

import threading
import time
import uuid
from concurrent.futures import FIRST_COMPLETED, ThreadPoolExecutor, wait
from pathlib import Path
from typing import Iterable, Iterator

from ._convert import file_info, sandbox_info
from ._pb import pb
from ._upload import (
    PART_BYTES,
    STREAM_LANES,
    STREAM_PART_BUFFERS,
    STREAM_PART_BYTES,
    SourceError,
    UploadOptions,
    UploadProgress,
    buffered_parts,
    check_part_ack,
    raise_if_expired,
    retry_delay,
    retryable,
    should_refresh_expiry,
    source_chunks,
    stat_fallback,
    submit_blocking,
)
from .errors import (
    FileNotFoundError,
    FileTooLargeError,
    IncompleteWriteError,
    SandboxError,
    SessionNotFoundError,
    StreamClosedError,
    UploadStalledError,
    ensure_full_write,
    map_rpc_error,
    map_write_error,
)
from .models import FileInfo

# The data plane refuses unary ReadFile/WriteFile above this, so larger content goes over the stream RPCs.
MAX_UNARY_FILE_BYTES = 32 << 20
_WRITE_STREAM_CHUNK_BYTES = 1 << 20


_PARALLEL_READ_LANES = 8
_PARALLEL_READ_MIN_PART_BYTES = 8 << 20


def _parallel_read_ranges(size: int, lanes: int) -> list[tuple[int, int]]:
    part = -(-size // lanes)
    return [(offset, min(size, offset + part)) for offset in range(0, size, part)]


def _parallel_read_lane_count(size: int) -> int:
    return max(1, min(_PARALLEL_READ_LANES, -(-size // _PARALLEL_READ_MIN_PART_BYTES)))


# Larger files are read over one stream instead of allocating the size the sandbox reports up front.
_PARALLEL_READ_MAX_BYTES = 1 << 30


def _lanes(rpc, count: int) -> list:
    lanes = getattr(rpc, "lanes", None)
    return lanes(count) if callable(lanes) else [rpc]


def _parallel_read_size_ok(size: int) -> bool:
    return 0 < size <= _PARALLEL_READ_MAX_BYTES


class _SizeChanged(Exception):
    pass


class _Stopped(SandboxError):
    """A sibling range or part failed, so this one stopped early."""


def _read_range_into(
    rpc, session_id: str, path: str, size: int, buf: memoryview, offset: int, end: int, stop: threading.Event
) -> None:
    at = offset
    req = pb.ReadFileStreamRequest(session_id=session_id, path=path, offset=offset, length=end - offset)
    for frame in rpc.read_file_stream(req):
        if stop.is_set():
            raise _Stopped()
        if frame.total_size != size or at + len(frame.data) > end:
            raise _SizeChanged()
        buf[at : at + len(frame.data)] = frame.data
        at += len(frame.data)
        if frame.eof:
            break
    if at != end:
        raise _SizeChanged()


def _file_identity(stat_response) -> tuple[int, int] | None:
    return (stat_response.size, stat_response.modified_unix_ns) if stat_response.exists else None


def _stat_identity(rpc, session_id: str, path: str) -> tuple[int, int] | None:
    try:
        return _file_identity(rpc.stat(pb.StatRequest(session_id=session_id, path=path)))
    except Exception:
        return None


def _read_parallel(rpc, session_id: str, path: str, size: int) -> bytes | None:
    """Read ``size`` bytes of ``path`` as byte ranges over several data-plane connections at once.

    Returns None when a range failed, or the file changed during the read, so the caller can fall back to one stream.
    """
    # Each lane opens the path itself, so a replace between their opens would mix two versions of the file.
    before = _stat_identity(rpc, session_id, path)
    if before is None or before[0] != size:
        return None
    rpcs = _lanes(rpc, _parallel_read_lane_count(size))
    buf = bytearray(size)
    view = memoryview(buf)
    ranges = _parallel_read_ranges(size, len(rpcs))
    stop = threading.Event()

    def read(lane, offset: int, end: int) -> bool:
        try:
            _read_range_into(lane, session_id, path, size, view, offset, end, stop)
            return True
        except Exception:
            stop.set()
            return False

    try:
        with ThreadPoolExecutor(max_workers=len(ranges)) as pool:
            futures = [pool.submit(read, lane, offset, end) for lane, (offset, end) in zip(rpcs, ranges)]
        complete = all(future.result() for future in futures)
    finally:
        view.release()
    if not complete or _stat_identity(rpc, session_id, path) != before:
        return None
    return bytes(buf)


def _large_write_target(resp) -> tuple[int, bool]:
    """Return the mode a large write keeps and whether the server accepts parallel write parts.

    The mode keeps an existing file's permission bits through the stream's temp-and-rename, as unary WriteFile does.
    """
    mode = 0o644 if not resp.exists or resp.is_dir else resp.mode & 0o777
    return mode, resp.supports_parallel_file_writes


def _write_chunks(data: bytes | bytearray | memoryview) -> Iterable[bytes]:
    view = memoryview(data)
    for offset in range(0, len(view), _WRITE_STREAM_CHUNK_BYTES):
        yield bytes(view[offset : offset + _WRITE_STREAM_CHUNK_BYTES])


def _stream_write(
    rpc,
    session_id: str,
    path: str,
    chunks: Iterable[bytes],
    *,
    mode: int = 0o644,
    truncate: bool = True,
    sync: bool = False,
    privileged: bool = False,
    user: str = "",
    options: UploadOptions,
    part: tuple[str, int, int] | None = None,
    resumable: bool = False,
    finish: bool = False,
    shared: UploadProgress | None = None,
):
    """Send one write stream on ``rpc``: a whole file, or one ``(upload_id, offset, total_size)`` part of a parallel write."""
    sent = 0
    sent_all = False
    source_errors: list[Exception] = []
    upload_id, offset, total_size = part or ("", 0, 0)

    start = pb.WriteFileStreamStart(
        session_id=session_id,
        path=path,
        mode=mode,
        truncate=truncate,
        sync=sync,
        privileged=privileged,
        user=user,
        upload_id=upload_id,
        offset=offset,
        total_size=total_size,
        resumable=resumable,
        finish_upload=finish,
        create_upload=resumable and not shared.acknowledged,
    )

    def requests():
        nonlocal sent, sent_all
        yield pb.WriteFileStreamRequest(start=start)
        try:
            for chunk in source_chunks(chunks, progress):
                if isinstance(chunk, str):
                    chunk = chunk.encode()
                sent += len(chunk)
                yield pb.WriteFileStreamRequest(data=chunk)
        except Exception as err:
            source_errors.append(err)  # grpc reports only "Exception iterating requests!"
            raise
        sent_all = True
        progress.advance(unacked=min(sent, PART_BYTES))

    try:
        write_file_stream = rpc.write_file_stream
        progress = UploadProgress(options, shared=shared)
        resp = progress.call(write_file_stream, requests())
    except Exception as err:
        if source_errors:
            source = source_errors[0]
            if part or isinstance(source, UploadStalledError):
                raise source
            raise SourceError(source) from source
        mapped = map_write_error(err)
        if mapped is err:
            raise
        raise mapped from err
    # An early OK would otherwise truncate silently; this only catches frames not yet handed to the transport.
    if not sent_all:
        raise StreamClosedError("server ended the write stream before all data was sent")
    ensure_full_write(path, sent, resp.bytes_written)
    if resumable:
        check_part_ack(start, resp)
        shared.acknowledged = True
    return resp


def _parallel_writes_unavailable(err: BaseException) -> bool:
    return "does not support parallel file writes" in str(err)


def _check_parallel_responses(path: str, upload_id: str, responses: list, *, resumable: bool) -> str:
    if any(resp.upload_id != upload_id for resp in responses):
        return "unsupported"
    committed = sum(1 for resp in responses if resp.committed)
    # Fall back to one stream when no part committed: the upload was never renamed into place.
    if committed == 0 and not resumable:
        return "part-failed"
    if committed != 1:
        raise IncompleteWriteError(f"write incomplete: {path}: the sandbox did not commit the parallel write exactly once")
    return "written"


def _write_part(
    rpc, session_id: str, path: str, data: bytes | bytearray | memoryview, *,
    mode: int, options: UploadOptions, part: tuple[str, int, int], sync: bool = False, finish: bool = False,
    shared: UploadProgress | None = None,
):
    for attempt in range(options.retries + 1):
        try:
            return _stream_write(
                rpc, session_id, path, _write_chunks(data), mode=mode, sync=sync, options=options,
                part=part, resumable=True, finish=finish, shared=shared,
            )
        except SandboxError as err:
            if attempt == options.retries or not retryable(err) or (shared is not None and shared.stopped):
                raise
            time.sleep(retry_delay(attempt))


def _write_parallel(
    rpc, session_id: str, path: str, data: bytes, mode: int, options: UploadOptions, resumable: bool,
) -> str:
    """Write ``data`` as concurrent parts that the sandbox assembles and renames into place.

    Returns "written", or else "single-lane", "unsupported" or "part-failed" and the caller writes one stream.
    "unsupported" means the sandbox wrote a part as the whole file, so the file must be written again; "part-failed"
    means the upload was not committed, so the target is untouched.
    """
    rpcs = _lanes(rpc, _parallel_read_lane_count(len(data)))
    if len(rpcs) < 2 and not resumable:
        return "single-lane"
    upload_id = uuid.uuid4().hex
    view = memoryview(data)
    shared = UploadProgress(options)
    stop = threading.Event()
    failures = []

    def chunks(offset: int, end: int) -> Iterable[bytes]:
        for chunk in _write_chunks(view[offset:end]):
            if stop.is_set():
                raise _Stopped("another part of the parallel write failed")
            yield chunk

    # Every lane carries the same number of parts.
    rounds = -(-len(data) // (len(rpcs) * PART_BYTES)) if resumable else 1
    ranges = _parallel_read_ranges(len(data), len(rpcs) * rounds)

    def write_part(lane, offset, end):
        return _write_part(
            lane, session_id, path, view[offset:end],
            mode=mode, options=options, part=(upload_id, offset, len(data)), shared=shared,
        )

    def write(lane, index):
        try:
            if resumable:
                results = []
                for offset, end in ranges[index :: senders]:
                    if stop.is_set():
                        break
                    results.append(write_part(lane, offset, end))
                return results
            offset, end = ranges[index]
            response = _stream_write(
                lane, session_id, path, chunks(offset, end), mode=mode, options=options,
                part=(upload_id, offset, len(data)), shared=shared,
            )
            return [response]
        except BaseException as err:
            failures.append(err)  # the first one is the cause; stopping the others makes them fail too
            stop.set()
            if resumable:
                shared.stop()
            raise

    # Two parts per lane keep its connection busy: an idle one restarts slowly behind a congested uplink.
    senders = min(len(ranges), 2 * len(rpcs))
    with ThreadPoolExecutor(max_workers=senders) as pool:
        futures = [pool.submit(write, rpcs[i % len(rpcs)], i) for i in range(senders)]
        responses = []
        errors = []
        for future in futures:
            try:
                responses.extend(future.result())
            except Exception as err:
                errors.append(err)
    errors = [err for err in errors if not isinstance(err, _Stopped)] or errors
    if errors:
        stalled = None if resumable else next((err for err in errors if isinstance(err, UploadStalledError)), None)
        if stalled:
            raise stalled
        if resumable:
            raise failures[0]
        return "unsupported" if _parallel_writes_unavailable(errors[0]) else "part-failed"
    return _check_parallel_responses(path, upload_id, responses, resumable=resumable)


class SandboxFS:
    def __init__(self, rpc, session_id: str, resolve_rpc=None, *, sandbox=None) -> None:
        self._rpc = rpc
        self._session_id = session_id
        self._sandbox = sandbox
        self._options = getattr(sandbox._client, "_upload_options", UploadOptions()) if sandbox else UploadOptions()
        # Resolved per call so fs picks up a data plane bootstrapped or resumed after init; absent in bare tests.
        self._resolve_rpc = resolve_rpc
        # Set once this sandbox refused a parallel write, so later large writes use one stream.
        self._parallel_writes_unavailable = False

    def _file_rpc(self, user: str | None):
        return self._rpc if self._resolve_rpc is None else self._resolve_rpc(user)

    def _upload_stat(self, rpc, request):
        stat = getattr(rpc, "stat", None)
        if stat is None:
            return pb.StatResponse()
        progress = UploadProgress(self._options)
        for attempt in range(self._options.retries + 1):
            try:
                return progress.call(stat, request)
            except Exception as err:
                if attempt == self._options.retries or not retryable(err):
                    return stat_fallback(err)
                time.sleep(retry_delay(attempt))

    def _check_expiry(self, err):
        if not should_refresh_expiry(self._sandbox, err):
            return
        rpc = self._sandbox._client._rpc
        request = pb.GetSessionRequest(session_id=self._session_id)
        try:
            response = UploadProgress(self._options, refresh=True).call(rpc.get_session, request)
            latest = sandbox_info(response.session)
        except Exception as refresh_err:
            # Only a missing session proves the expiry.
            if not isinstance(map_rpc_error(refresh_err), SessionNotFoundError):
                return
            latest = None
        raise_if_expired(self._sandbox, err, latest)

    def write_bytes(self, path: str, data: bytes, *, user: str | None = None) -> None:
        """Write content as the session user or a named user. Files above 32 MiB use streaming."""
        user = user or ""
        try:
            if len(data) <= MAX_UNARY_FILE_BYTES:
                request = pb.WriteFileRequest(session_id=self._session_id, path=path, content=data, user=user)
                rpc = self._file_rpc(user)
                write_file = rpc.write_file
                progress = UploadProgress(self._options)
                progress.advance(unacked=len(data))
                resp = progress.call(write_file, request)
                ensure_full_write(path, len(data), resp.size_bytes)
                return
            request = pb.StatRequest(session_id=self._session_id, path=path, user=user)
            rpc = self._file_rpc(user)
            resp = self._upload_stat(rpc, request)
            mode, parallel = _large_write_target(resp)
            resumable = getattr(resp, "supports_resumable_file_writes", False)
            if not user and (resumable or parallel and not self._parallel_writes_unavailable):
                outcome = _write_parallel(rpc, self._session_id, path, data, mode, self._options, resumable)
                if outcome == "written":
                    return
                if outcome == "unsupported":
                    self._parallel_writes_unavailable = True
            _stream_write(
                rpc, self._session_id, path, _write_chunks(data), mode=mode, user=user, options=self._options,
            )
        except Exception as err:
            self._check_expiry(err)
            mapped = map_write_error(err)
            if mapped is err:
                raise
            raise mapped from err

    def write_text(self, path: str, text: str, *, encoding: str = "utf-8", user: str | None = None) -> None:
        self.write_bytes(path, text.encode(encoding), user=user)

    def read_bytes(self, path: str, *, user: str | None = None) -> bytes:
        """Read a file as ``user`` (the session's default user when omitted); above 32 MiB it is read over ``read_stream``."""
        user = user or ""
        try:
            req = pb.ReadFileRequest(session_id=self._session_id, path=path, user=user)
            rpc = self._file_rpc(user)
            resp = rpc.read_file(req)
            return bytes(resp.content)
        except Exception as err:
            mapped = map_rpc_error(err)
            if not isinstance(mapped, FileTooLargeError):
                raise mapped from err
        if _parallel_read_size_ok(mapped.size_bytes) and not user:
            content = _read_parallel(rpc, self._session_id, path, mapped.size_bytes)
            if content is not None:
                return content
        return b"".join(self.read_stream(path, user=user))

    def read_text(self, path: str, *, encoding: str = "utf-8", user: str | None = None) -> str:
        return self.read_bytes(path, user=user).decode(encoding, errors="replace")

    def read_stream(
        self, path: str, *, offset: int = 0, length: int = 0, chunk_bytes: int = 0, user: str | None = None
    ) -> Iterable[bytes]:
        req = pb.ReadFileStreamRequest(
            session_id=self._session_id,
            path=path,
            offset=offset,
            length=length,
            chunk_bytes=chunk_bytes,
            user=user or "",
        )
        # Reject unsupported named users before returning the iterator.
        if user:
            self._file_rpc(user)
        return self._read_stream_frames(req)

    def _read_stream_frames(self, req) -> Iterator[bytes]:
        try:
            # A pause between obtaining and consuming the iterator can change the host.
            for frame in self._file_rpc(req.user).read_file_stream(req):
                if frame.data:
                    yield bytes(frame.data)
                if frame.eof:
                    return
        except Exception as err:
            raise map_rpc_error(err) from err

    def write_stream(
        self,
        path: str,
        chunks: Iterable[bytes],
        *,
        mode: int = 0o644,
        truncate: bool = True,
        sync: bool = False,
        privileged: bool = False,
        user: str | None = None,
    ) -> None:
        """Streams chunks to path as ``user`` (the session's default user when omitted); ``privileged`` writes outside the workdir as root; setuid, setgid and sticky bits are never applied."""
        # Reject invalid input before a paused sandbox resumes for it.
        pb.WriteFileStreamStart(
            session_id=self._session_id, path=path, mode=mode, truncate=truncate,
            sync=sync, privileged=privileged, user=user or "",
        )
        try:
            rpc = self._file_rpc(user)
            if truncate and not user and not privileged:
                stat = self._upload_stat(rpc, pb.StatRequest(session_id=self._session_id, path=path))
                resumable = getattr(stat, "supports_resumable_file_writes", False)
            else:
                resumable = False
            if not resumable:
                _stream_write(
                    rpc, self._session_id, path, chunks, mode=mode, truncate=truncate, sync=sync,
                    privileged=privileged, user=user or "", options=self._options,
                )
                return
            self._stream_parts(rpc, path, chunks, mode=mode, sync=sync)
        except SourceError as err:
            if isinstance(err.error, SandboxError):
                raise err.error
            raise SandboxError(str(err.error)) from err.error
        except SandboxError as err:
            self._check_expiry(err)
            raise

    def _stream_parts(self, rpc, path: str, chunks: Iterable[bytes], *, mode: int, sync: bool) -> None:
        upload_id = uuid.uuid4().hex
        offset = 0
        shared = UploadProgress(self._options)
        stopped = threading.Event()
        parts = buffered_parts(chunks, stopped)
        lanes = None
        sending = set()

        def send(lane, data, offset, finish):
            _write_part(
                lane, self._session_id, path, data, mode=mode, sync=sync, options=self._options,
                part=(upload_id, offset, 0), finish=finish, shared=shared,
            )

        def settle(*source):
            done, _ = wait([*source, *sending], return_when=FIRST_COMPLETED)
            for part in done.intersection(sending):
                sending.remove(part)
                part.result()

        try:
            while True:
                source = submit_blocking(next, parts, None)
                # Only the parts in flight are timed while the caller's source is awaited.
                while not source.done():
                    settle(source)
                data = source.result() or b""
                if len(data) < STREAM_PART_BYTES:
                    while sending:
                        settle()
                    send(rpc, data, offset, True)
                    return
                lanes = lanes or _lanes(rpc, STREAM_LANES)
                lane = lanes[offset // STREAM_PART_BYTES % len(lanes)]
                sending.add(submit_blocking(send, lane, data, offset, False))
                while len(sending) >= STREAM_PART_BUFFERS - 1:
                    settle()
                offset += len(data)
        finally:
            stopped.set()
            shared.stop()

    def upload(self, local_path: str | Path, remote_path: str, *, chunk_bytes: int = 1024 * 1024) -> None:
        path = Path(local_path)

        def chunks():
            with path.open("rb") as handle:
                while True:
                    data = handle.read(chunk_bytes)
                    if not data:
                        return
                    yield data

        self.write_stream(remote_path, chunks())

    def download(self, remote_path: str, local_path: str | Path) -> None:
        path = Path(local_path)
        with path.open("wb") as handle:
            for chunk in self.read_stream(remote_path):
                handle.write(chunk)

    def stat(self, path: str, *, user: str | None = None) -> FileInfo:
        try:
            req = pb.StatRequest(session_id=self._session_id, path=path, user=user or "")
            rpc = self._file_rpc(user)
            resp = rpc.stat(req)
        except Exception as err:
            raise map_rpc_error(err) from err
        if not resp.exists:
            raise FileNotFoundError(f"no such file or directory: {path}")
        return file_info(path, resp)

    def mkdir(self, path: str, *, recursive: bool = True, mode: int = 0o755, user: str | None = None) -> None:
        try:
            req = pb.MkdirRequest(session_id=self._session_id, path=path, recursive=recursive, mode=mode, user=user or "")
            rpc = self._file_rpc(user)
            rpc.mkdir(req)
        except Exception as err:
            raise map_rpc_error(err) from err

    def remove(self, path: str, *, recursive: bool = True, user: str | None = None) -> None:
        try:
            req = pb.RemoveRequest(session_id=self._session_id, path=path, recursive=recursive, user=user or "")
            rpc = self._file_rpc(user)
            rpc.remove(req)
        except Exception as err:
            raise map_rpc_error(err) from err

    def list(self, path: str, *, include_hidden: bool = False, user: str | None = None) -> list[FileInfo]:
        try:
            req = pb.ListRequest(session_id=self._session_id, path=path, include_hidden=include_hidden, user=user or "")
            rpc = self._file_rpc(user)
            resp = rpc.list(req)
            return [
                FileInfo(
                    path=entry.name,
                    size=int(entry.size),
                    mode=entry.mode,
                    is_dir=entry.is_dir,
                    modified_unix_ns=int(entry.modified_unix_ns),
                )
                for entry in resp.entries
            ]
        except Exception as err:
            raise map_rpc_error(err) from err
