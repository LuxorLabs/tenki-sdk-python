from __future__ import annotations

import threading
import uuid
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from typing import Iterable, Iterator

from ._convert import file_info
from ._pb import pb
from .errors import FileNotFoundError, FileTooLargeError, IncompleteWriteError, SandboxError, StreamClosedError, ensure_full_write, map_rpc_error, map_write_error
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
    lanes = getattr(rpc, "lanes", None)
    rpcs = lanes(_parallel_read_lane_count(size)) if callable(lanes) else [rpc]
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


def _write_chunks(data: bytes | memoryview) -> Iterable[bytes]:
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
    part: tuple[str, int, int] | None = None,
):
    """Send one write stream on ``rpc``: a whole file, or one ``(upload_id, offset, total_size)`` part of a parallel write."""
    sent = 0
    sent_all = False
    source_errors: list[Exception] = []
    upload_id, offset, total_size = part or ("", 0, 0)

    def requests():
        nonlocal sent, sent_all
        yield pb.WriteFileStreamRequest(
            start=pb.WriteFileStreamStart(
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
            )
        )
        try:
            for chunk in chunks:
                if isinstance(chunk, str):
                    chunk = chunk.encode()
                sent += len(chunk)
                yield pb.WriteFileStreamRequest(data=chunk)
        except Exception as err:
            source_errors.append(err)  # grpc reports only "Exception iterating requests!"
            raise
        sent_all = True

    try:
        resp = rpc.write_file_stream(requests())
    except Exception as err:
        if source_errors:
            source = source_errors[0]
            if isinstance(source, SandboxError):
                raise source
            raise SandboxError(str(source)) from source
        raise map_write_error(err) from err
    # An early OK would otherwise truncate silently; this only catches frames not yet handed to the transport.
    if not sent_all:
        raise StreamClosedError("server ended the write stream before all data was sent")
    ensure_full_write(path, sent, resp.bytes_written)
    return resp


def _parallel_writes_unavailable(err: BaseException) -> bool:
    return "does not support parallel file writes" in str(err)


def _check_parallel_responses(path: str, upload_id: str, responses: list) -> str:
    if any(resp.upload_id != upload_id for resp in responses):
        return "unsupported"
    committed = sum(1 for resp in responses if resp.committed)
    # Fall back to one stream when no part committed: the upload was never renamed into place.
    if committed == 0:
        return "part-failed"
    if committed != 1:
        raise IncompleteWriteError(f"write incomplete: {path}: the sandbox did not commit the parallel write exactly once")
    return "written"


def _write_parallel(rpc, session_id: str, path: str, data: bytes, mode: int) -> str:
    """Write ``data`` as concurrent parts that the sandbox assembles and renames into place.

    Returns "written", or else "single-lane", "unsupported" or "part-failed" and the caller writes one stream.
    "unsupported" means the sandbox wrote a part as the whole file, so the file must be written again; "part-failed"
    means the upload was not committed, so the target is untouched.
    """
    lanes = getattr(rpc, "lanes", None)
    rpcs = lanes(_parallel_read_lane_count(len(data))) if callable(lanes) else [rpc]
    if len(rpcs) < 2:
        return "single-lane"
    upload_id = uuid.uuid4().hex
    ranges = _parallel_read_ranges(len(data), len(rpcs))
    view = memoryview(data)
    stop = threading.Event()

    def chunks(offset: int, end: int) -> Iterable[bytes]:
        for chunk in _write_chunks(view[offset:end]):
            if stop.is_set():
                raise _Stopped("another part of the parallel write failed")
            yield chunk

    def write(lane, offset: int, end: int):
        try:
            return _stream_write(
                lane, session_id, path, chunks(offset, end), mode=mode, part=(upload_id, offset, len(data))
            )
        except BaseException:
            stop.set()
            raise

    with ThreadPoolExecutor(max_workers=len(ranges)) as pool:
        futures = [pool.submit(write, lane, offset, end) for lane, (offset, end) in zip(rpcs, ranges)]
        responses, errors = [], []
        for future in futures:
            try:
                responses.append(future.result())
            except Exception as err:
                errors.append(err)
    errors = [err for err in errors if not isinstance(err, _Stopped)] or errors
    if errors:
        return "unsupported" if _parallel_writes_unavailable(errors[0]) else "part-failed"
    return _check_parallel_responses(path, upload_id, responses)


class SandboxFS:
    def __init__(self, rpc, session_id: str, require_file_user=None) -> None:
        self._rpc = rpc
        self._session_id = session_id
        # Refuses a named user before a call when the host would act as the session user; absent in bare tests.
        self._require_file_user = require_file_user
        # Set once this sandbox refused a parallel write, so later large writes use one stream.
        self._parallel_writes_unavailable = False

    def _check_user(self, user: str | None) -> None:
        if user and self._require_file_user is not None:
            self._require_file_user(user)

    def write_bytes(self, path: str, data: bytes, *, user: str | None = None) -> None:
        """Write content as ``user`` (the session's default user when omitted); above 32 MiB it is streamed, in parallel parts when the sandbox supports it."""
        user = user or ""
        self._check_user(user)
        if len(data) > MAX_UNARY_FILE_BYTES:
            try:
                resp = self._rpc.stat(pb.StatRequest(session_id=self._session_id, path=path, user=user))
            except Exception as err:
                raise map_rpc_error(err) from err
            mode, parallel = _large_write_target(resp)
            # Only a server that advertises parts may get them: an older one writes each part as the whole file.
            # Parallel parts do not carry a user yet, so a named user streams the file in one piece.
            if parallel and not self._parallel_writes_unavailable and not user:
                outcome = _write_parallel(self._rpc, self._session_id, path, data, mode)
                if outcome == "written":
                    return
                if outcome == "unsupported":
                    self._parallel_writes_unavailable = True
            self.write_stream(path, _write_chunks(data), mode=mode, user=user)
            return
        try:
            resp = self._rpc.write_file(pb.WriteFileRequest(session_id=self._session_id, path=path, content=data, user=user))
        except Exception as err:
            raise map_write_error(err) from err
        ensure_full_write(path, len(data), resp.size_bytes)

    def write_text(self, path: str, text: str, *, encoding: str = "utf-8", user: str | None = None) -> None:
        self.write_bytes(path, text.encode(encoding), user=user)

    def read_bytes(self, path: str, *, user: str | None = None) -> bytes:
        """Read a file as ``user`` (the session's default user when omitted); above 32 MiB it is read over ``read_stream``."""
        user = user or ""
        self._check_user(user)
        try:
            resp = self._rpc.read_file(pb.ReadFileRequest(session_id=self._session_id, path=path, user=user))
            return bytes(resp.content)
        except Exception as err:
            mapped = map_rpc_error(err)
            if not isinstance(mapped, FileTooLargeError):
                raise mapped from err
        if _parallel_read_size_ok(mapped.size_bytes) and not user:
            content = _read_parallel(self._rpc, self._session_id, path, mapped.size_bytes)
            if content is not None:
                return content
        return b"".join(self.read_stream(path, user=user))

    def read_text(self, path: str, *, encoding: str = "utf-8", user: str | None = None) -> str:
        return self.read_bytes(path, user=user).decode(encoding, errors="replace")

    def read_stream(
        self, path: str, *, offset: int = 0, length: int = 0, chunk_bytes: int = 0, user: str | None = None
    ) -> Iterable[bytes]:
        # Refuses a named user when called, not when the first chunk is pulled.
        self._check_user(user)
        req = pb.ReadFileStreamRequest(
            session_id=self._session_id,
            path=path,
            offset=offset,
            length=length,
            chunk_bytes=chunk_bytes,
            user=user or "",
        )
        return self._read_stream_frames(req)

    def _read_stream_frames(self, req) -> Iterator[bytes]:
        try:
            for frame in self._rpc.read_file_stream(req):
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
        self._check_user(user)
        _stream_write(
            self._rpc, self._session_id, path, chunks, mode=mode, truncate=truncate, sync=sync, privileged=privileged,
            user=user or "",
        )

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
        self._check_user(user)
        try:
            resp = self._rpc.stat(pb.StatRequest(session_id=self._session_id, path=path, user=user or ""))
        except Exception as err:
            raise map_rpc_error(err) from err
        if not resp.exists:
            raise FileNotFoundError(f"no such file or directory: {path}")
        return file_info(path, resp)

    def mkdir(self, path: str, *, recursive: bool = True, mode: int = 0o755, user: str | None = None) -> None:
        self._check_user(user)
        try:
            self._rpc.mkdir(pb.MkdirRequest(session_id=self._session_id, path=path, recursive=recursive, mode=mode, user=user or ""))
        except Exception as err:
            raise map_rpc_error(err) from err

    def remove(self, path: str, *, recursive: bool = True, user: str | None = None) -> None:
        self._check_user(user)
        try:
            self._rpc.remove(pb.RemoveRequest(session_id=self._session_id, path=path, recursive=recursive, user=user or ""))
        except Exception as err:
            raise map_rpc_error(err) from err

    def list(self, path: str, *, include_hidden: bool = False, user: str | None = None) -> list[FileInfo]:
        self._check_user(user)
        try:
            resp = self._rpc.list(
                pb.ListRequest(session_id=self._session_id, path=path, include_hidden=include_hidden, user=user or "")
            )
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
