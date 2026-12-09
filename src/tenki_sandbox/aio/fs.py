from __future__ import annotations

import asyncio
import uuid
from pathlib import Path
from typing import AsyncIterable, AsyncIterator, Iterable

from .._convert import file_info
from .._pb import pb
from ..fs import (
    MAX_UNARY_FILE_BYTES,
    _check_parallel_responses,
    _file_identity,
    _large_write_target,
    _parallel_read_lane_count,
    _parallel_read_ranges,
    _parallel_read_size_ok,
    _parallel_writes_unavailable,
    _SizeChanged,
    _write_chunks,
)
from ..errors import FileNotFoundError, FileTooLargeError, SandboxError, StreamClosedError, ensure_full_write, map_rpc_error, map_write_error
from ..models import FileInfo


async def _aiter_chunks(chunks: Iterable[bytes] | AsyncIterable[bytes]) -> AsyncIterator[bytes]:
    if hasattr(chunks, "__aiter__"):
        async for chunk in chunks:  # type: ignore[union-attr]
            yield chunk
    else:
        for chunk in chunks:  # type: ignore[union-attr]
            yield chunk


async def _read_range_into(rpc, session_id: str, path: str, size: int, buf: memoryview, offset: int, end: int) -> None:
    at = offset
    req = pb.ReadFileStreamRequest(session_id=session_id, path=path, offset=offset, length=end - offset)
    async for frame in rpc.read_file_stream(req):
        if frame.total_size != size or at + len(frame.data) > end:
            raise _SizeChanged()
        buf[at : at + len(frame.data)] = frame.data
        at += len(frame.data)
        if frame.eof:
            break
    if at != end:
        raise _SizeChanged()


async def _stat_identity(rpc, session_id: str, path: str) -> tuple[int, int] | None:
    try:
        return _file_identity(await rpc.stat(pb.StatRequest(session_id=session_id, path=path)))
    except Exception:
        return None


async def _read_parallel(rpc, session_id: str, path: str, size: int) -> bytes | None:
    """Read ``size`` bytes of ``path`` as byte ranges over several data-plane connections at once.

    Returns None when a range failed, or the file changed during the read, so the caller can fall back to one stream.
    """
    # Each lane opens the path itself, so a replace between their opens would mix two versions of the file.
    before = await _stat_identity(rpc, session_id, path)
    if before is None or before[0] != size:
        return None
    lanes = getattr(rpc, "lanes", None)
    rpcs = lanes(_parallel_read_lane_count(size)) if callable(lanes) else [rpc]
    buf = bytearray(size)
    view = memoryview(buf)
    ranges = _parallel_read_ranges(size, len(rpcs))
    tasks = [
        asyncio.ensure_future(_read_range_into(lane, session_id, path, size, view, offset, end))
        for lane, (offset, end) in zip(rpcs, ranges)
    ]
    try:
        await asyncio.gather(*tasks)
    except Exception:
        return None
    finally:
        for task in tasks:
            task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
        view.release()
    if await _stat_identity(rpc, session_id, path) != before:
        return None
    return bytes(buf)


async def _stream_write(
    rpc,
    session_id: str,
    path: str,
    chunks: Iterable[bytes] | AsyncIterable[bytes],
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

    async def requests():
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
            async for chunk in _aiter_chunks(chunks):
                if isinstance(chunk, str):
                    chunk = chunk.encode()
                sent += len(chunk)
                yield pb.WriteFileStreamRequest(data=chunk)
        except Exception as err:
            source_errors.append(err)  # grpc.aio surfaces it as CancelledError
            raise
        sent_all = True

    try:
        resp = await rpc.write_file_stream(requests())
    except (Exception, asyncio.CancelledError) as err:
        if source_errors:
            source = source_errors[0]
            if isinstance(source, SandboxError):
                raise source
            raise SandboxError(str(source)) from source
        if isinstance(err, asyncio.CancelledError):
            raise
        raise map_write_error(err) from err
    # An early OK would otherwise truncate silently; this only catches frames not yet handed to the transport.
    if not sent_all:
        raise StreamClosedError("server ended the write stream before all data was sent")
    ensure_full_write(path, sent, resp.bytes_written)
    return resp


async def _write_parallel(rpc, session_id: str, path: str, data: bytes, mode: int) -> str:
    """Async counterpart of ``tenki_sandbox.fs._write_parallel``."""
    lanes = getattr(rpc, "lanes", None)
    rpcs = lanes(_parallel_read_lane_count(len(data))) if callable(lanes) else [rpc]
    if len(rpcs) < 2:
        return "single-lane"
    upload_id = uuid.uuid4().hex
    view = memoryview(data)
    tasks = [
        asyncio.ensure_future(
            _stream_write(
                lane, session_id, path, _write_chunks(view[offset:end]), mode=mode, part=(upload_id, offset, len(data))
            )
        )
        for lane, (offset, end) in zip(rpcs, _parallel_read_ranges(len(data), len(rpcs)))
    ]
    # A failed part cancels the others rather than letting them upload the rest of the file for nothing.
    try:
        await asyncio.wait(tasks, return_when=asyncio.FIRST_EXCEPTION)
    finally:
        for task in tasks:
            task.cancel()
        results = await asyncio.gather(*tasks, return_exceptions=True)
    # Fall back to one stream when a lane failed or was cancelled while the caller was not, such as by a closed channel.
    if any(isinstance(r, BaseException) for r in results):
        errors = [r for r in results if isinstance(r, BaseException) and not isinstance(r, asyncio.CancelledError)]
        return "unsupported" if errors and _parallel_writes_unavailable(errors[0]) else "part-failed"
    return _check_parallel_responses(path, upload_id, list(results))


class AsyncSandboxFS:
    def __init__(self, resolve_rpc, session_id: str, require_file_user=None) -> None:
        # resolve_rpc is an async callable returning the data-plane rpc; it is
        # resolved per call so fs picks up a data plane bootstrapped after init.
        self._resolve_rpc = resolve_rpc
        self._session_id = session_id
        # Refuses a named user before a call when the host would act as the session user; absent in bare tests.
        self._require_file_user = require_file_user
        # Set once this sandbox refused a parallel write, so later large writes use one stream.
        self._parallel_writes_unavailable = False

    async def _check_user(self, user: str | None) -> None:
        if user and self._require_file_user is not None:
            await self._require_file_user(user)

    async def write_bytes(self, path: str, data: bytes, *, user: str | None = None) -> None:
        """Write content as ``user`` (the session's default user when omitted); above 32 MiB it is streamed, in parallel parts when the sandbox supports it."""
        user = user or ""
        await self._check_user(user)
        if len(data) > MAX_UNARY_FILE_BYTES:
            try:
                rpc = await self._resolve_rpc()
                resp = await rpc.stat(pb.StatRequest(session_id=self._session_id, path=path, user=user))
            except Exception as err:
                raise map_rpc_error(err) from err
            mode, parallel = _large_write_target(resp)
            # Only a server that advertises parts may get them: an older one writes each part as the whole file.
            # Parallel parts do not carry a user yet, so a named user streams the file in one piece.
            if parallel and not self._parallel_writes_unavailable and not user:
                outcome = await _write_parallel(await self._resolve_rpc(), self._session_id, path, data, mode)
                if outcome == "written":
                    return
                if outcome == "unsupported":
                    self._parallel_writes_unavailable = True
            await self.write_stream(path, _write_chunks(data), mode=mode, user=user)
            return
        try:
            rpc = await self._resolve_rpc()
            resp = await rpc.write_file(pb.WriteFileRequest(session_id=self._session_id, path=path, content=data, user=user))
        except Exception as err:
            raise map_write_error(err) from err
        ensure_full_write(path, len(data), resp.size_bytes)

    async def write_text(self, path: str, text: str, *, encoding: str = "utf-8", user: str | None = None) -> None:
        await self.write_bytes(path, text.encode(encoding), user=user)

    async def read_bytes(self, path: str, *, user: str | None = None) -> bytes:
        """Read a file as ``user`` (the session's default user when omitted); above 32 MiB it is read over ``read_stream``."""
        user = user or ""
        await self._check_user(user)
        try:
            rpc = await self._resolve_rpc()
            resp = await rpc.read_file(pb.ReadFileRequest(session_id=self._session_id, path=path, user=user))
            return bytes(resp.content)
        except Exception as err:
            mapped = map_rpc_error(err)
            if not isinstance(mapped, FileTooLargeError):
                raise mapped from err
        if _parallel_read_size_ok(mapped.size_bytes) and not user:
            content = await _read_parallel(await self._resolve_rpc(), self._session_id, path, mapped.size_bytes)
            if content is not None:
                return content
        return b"".join([chunk async for chunk in self.read_stream(path, user=user)])

    async def read_text(self, path: str, *, encoding: str = "utf-8", user: str | None = None) -> str:
        return (await self.read_bytes(path, user=user)).decode(encoding, errors="replace")

    async def read_stream(
        self, path: str, *, offset: int = 0, length: int = 0, chunk_bytes: int = 0, user: str | None = None
    ) -> AsyncIterator[bytes]:
        await self._check_user(user)
        req = pb.ReadFileStreamRequest(
            session_id=self._session_id,
            path=path,
            offset=offset,
            length=length,
            chunk_bytes=chunk_bytes,
            user=user or "",
        )
        try:
            rpc = await self._resolve_rpc()
            async for frame in rpc.read_file_stream(req):
                if frame.data:
                    yield bytes(frame.data)
                if frame.eof:
                    return
        except Exception as err:
            raise map_rpc_error(err) from err

    async def write_stream(
        self,
        path: str,
        chunks: Iterable[bytes] | AsyncIterable[bytes],
        *,
        mode: int = 0o644,
        truncate: bool = True,
        sync: bool = False,
        privileged: bool = False,
        user: str | None = None,
    ) -> None:
        """Streams chunks to path as ``user`` (the session's default user when omitted); ``privileged`` writes outside the workdir as root; setuid, setgid and sticky bits are never applied."""
        await self._check_user(user)
        await _stream_write(
            await self._resolve_rpc(),
            self._session_id,
            path,
            chunks,
            mode=mode,
            truncate=truncate,
            sync=sync,
            privileged=privileged,
            user=user or "",
        )

    async def upload(self, local_path: str | Path, remote_path: str, *, chunk_bytes: int = 1024 * 1024) -> None:
        path = Path(local_path)

        async def chunks():
            handle = await asyncio.to_thread(path.open, "rb")
            try:
                while True:
                    data = await asyncio.to_thread(handle.read, chunk_bytes)
                    if not data:
                        return
                    yield data
            finally:
                await asyncio.to_thread(handle.close)

        await self.write_stream(remote_path, chunks())

    async def download(self, remote_path: str, local_path: str | Path) -> None:
        path = Path(local_path)
        handle = await asyncio.to_thread(path.open, "wb")
        try:
            async for chunk in self.read_stream(remote_path):
                await asyncio.to_thread(handle.write, chunk)
        finally:
            await asyncio.to_thread(handle.close)

    async def stat(self, path: str, *, user: str | None = None) -> FileInfo:
        await self._check_user(user)
        try:
            rpc = await self._resolve_rpc()
            resp = await rpc.stat(pb.StatRequest(session_id=self._session_id, path=path, user=user or ""))
        except Exception as err:
            raise map_rpc_error(err) from err
        if not resp.exists:
            raise FileNotFoundError(f"no such file or directory: {path}")
        return file_info(path, resp)

    async def mkdir(self, path: str, *, recursive: bool = True, mode: int = 0o755, user: str | None = None) -> None:
        await self._check_user(user)
        try:
            rpc = await self._resolve_rpc()
            await rpc.mkdir(pb.MkdirRequest(session_id=self._session_id, path=path, recursive=recursive, mode=mode, user=user or ""))
        except Exception as err:
            raise map_rpc_error(err) from err

    async def remove(self, path: str, *, recursive: bool = True, user: str | None = None) -> None:
        await self._check_user(user)
        try:
            rpc = await self._resolve_rpc()
            await rpc.remove(pb.RemoveRequest(session_id=self._session_id, path=path, recursive=recursive, user=user or ""))
        except Exception as err:
            raise map_rpc_error(err) from err

    async def list(self, path: str, *, include_hidden: bool = False, user: str | None = None) -> list[FileInfo]:
        await self._check_user(user)
        try:
            rpc = await self._resolve_rpc()
            resp = await rpc.list(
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
