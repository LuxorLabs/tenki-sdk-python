from __future__ import annotations

import asyncio
import threading
import uuid
from pathlib import Path
from typing import AsyncIterable, AsyncIterator, Iterable

from .._convert import file_info, sandbox_info
from .._pb import pb
from .._upload import (
    PART_BYTES,
    STREAM_LANES,
    STREAM_PART_BUFFERS,
    STREAM_PART_BYTES,
    PartBuffer,
    SourceError,
    UploadOptions,
    UploadProgress,
    buffered_parts,
    check_part_ack,
    raise_if_expired,
    retry_delay,
    retryable,
    should_refresh_expiry,
    source_chunks_async,
    stat_fallback,
    submit_blocking,
)
from ..fs import (
    MAX_UNARY_FILE_BYTES,
    _check_parallel_responses,
    _file_identity,
    _lanes,
    _large_write_target,
    _parallel_read_lane_count,
    _parallel_read_ranges,
    _parallel_read_size_ok,
    _parallel_writes_unavailable,
    _SizeChanged,
    _write_chunks,
)
from ..errors import (
    FileNotFoundError,
    FileTooLargeError,
    SandboxError,
    SessionNotFoundError,
    StreamClosedError,
    UploadStalledError,
    ensure_full_write,
    map_rpc_error,
    map_write_error,
)
from ..models import FileInfo


async def _aiter_chunks(chunks, *, buffered: bool) -> AsyncIterator[bytes]:
    if hasattr(chunks, "__aiter__"):
        async for chunk in chunks:
            yield chunk
    elif buffered:
        for chunk in chunks:
            yield chunk
    else:
        iterator = iter(chunks)
        end = object()
        while True:
            chunk = await asyncio.wrap_future(submit_blocking(next, iterator, end))
            if chunk is end:
                return
            yield chunk


async def _parts(chunks):
    if not hasattr(chunks, "__aiter__"):
        stopped = threading.Event()
        parts = buffered_parts(chunks, stopped)
        try:
            while True:
                part = await asyncio.wrap_future(submit_blocking(next, parts, None))
                if part is None:
                    return
                yield part
        finally:
            stopped.set()

    buffer = PartBuffer()
    try:
        async for chunk in chunks:
            for part in buffer.feed(chunk):
                yield part
        if buffer.pending:
            yield buffer.pending
    except Exception as err:
        raise SourceError(err) from err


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
    rpcs = _lanes(rpc, _parallel_read_lane_count(size))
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
    options: UploadOptions,
    part: tuple[str, int, int] | None = None,
    resumable: bool = False,
    finish: bool = False,
    buffered: bool = False,
    shared: UploadProgress | None = None,
):
    """Send one write stream on ``rpc``: a whole file, or one ``(upload_id, offset, total_size)`` part of a parallel write."""
    sent = 0
    sent_all = False
    source_errors: list[Exception] = []
    upload_id, offset, total_size = part or ("", 0, 0)

    progress = UploadProgress(options, shared=shared)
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

    async def requests():
        nonlocal sent, sent_all
        yield pb.WriteFileStreamRequest(start=start)
        try:
            async for chunk in source_chunks_async(_aiter_chunks(chunks, buffered=buffered or part is not None), progress):
                if isinstance(chunk, str):
                    chunk = chunk.encode()
                sent += len(chunk)
                yield pb.WriteFileStreamRequest(data=chunk)
        except Exception as err:
            source_errors.append(err)  # grpc.aio surfaces it as CancelledError
            raise
        sent_all = True
        progress.advance(unacked=min(sent, PART_BYTES))

    try:
        resp = await progress.wait_async(rpc.write_file_stream(requests()))
    except (Exception, asyncio.CancelledError) as err:
        if source_errors and not progress.caller_cancelled:
            source = source_errors[0]
            if part or isinstance(source, UploadStalledError):
                raise source
            raise SourceError(source) from source
        if isinstance(err, asyncio.CancelledError):
            raise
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


async def _write_part(
    rpc, session_id: str, path: str, data: bytes | bytearray | memoryview, *,
    mode: int, options: UploadOptions, part: tuple[str, int, int], sync: bool = False, finish: bool = False,
    shared: UploadProgress | None = None,
):
    for attempt in range(options.retries + 1):
        try:
            return await _stream_write(
                rpc, session_id, path, _write_chunks(data), mode=mode, sync=sync, options=options,
                part=part, resumable=True, finish=finish, shared=shared,
            )
        except SandboxError as err:
            if attempt == options.retries or not retryable(err):
                raise
            await asyncio.sleep(retry_delay(attempt))


async def _write_parallel(
    rpc, session_id: str, path: str, data: bytes, mode: int, options: UploadOptions, resumable: bool,
) -> str:
    """Async counterpart of ``tenki_sandbox.fs._write_parallel``."""
    rpcs = _lanes(rpc, _parallel_read_lane_count(len(data)))
    if len(rpcs) < 2 and not resumable:
        return "single-lane"
    upload_id = uuid.uuid4().hex
    view = memoryview(data)
    shared = UploadProgress(options)
    # Every lane carries the same number of parts.
    rounds = -(-len(data) // (len(rpcs) * PART_BYTES)) if resumable else 1
    ranges = _parallel_read_ranges(len(data), len(rpcs) * rounds)

    async def write_part(lane, offset, end):
        return await _write_part(
            lane, session_id, path, view[offset:end],
            mode=mode, options=options, part=(upload_id, offset, len(data)), shared=shared,
        )

    async def write(lane, index):
        if resumable:
            results = []
            for offset, end in ranges[index :: senders]:
                results.append(await write_part(lane, offset, end))
            return results
        offset, end = ranges[index]
        response = await _stream_write(
            lane, session_id, path, _write_chunks(view[offset:end]), mode=mode, options=options,
            part=(upload_id, offset, len(data)), shared=shared,
        )
        return [response]

    # Two parts per lane keep its connection busy: an idle one restarts slowly behind a congested uplink.
    senders = min(len(ranges), 2 * len(rpcs))
    tasks = [asyncio.create_task(write(rpcs[i % len(rpcs)], i)) for i in range(senders)]
    try:
        await asyncio.wait(tasks, return_when=asyncio.FIRST_EXCEPTION)
    finally:
        for task in tasks:
            task.cancel()
        results = await asyncio.gather(*tasks, return_exceptions=True)
    if any(isinstance(r, BaseException) for r in results):
        errors = [r for r in results if isinstance(r, Exception)]
        stalled = next((err for err in errors if isinstance(err, UploadStalledError)), None)
        if stalled:
            raise stalled
        if resumable and errors:
            raise errors[0]
        return "unsupported" if errors and _parallel_writes_unavailable(errors[0]) else "part-failed"
    responses = [response for lane in results for response in lane]
    return _check_parallel_responses(path, upload_id, responses, resumable=resumable)


class AsyncSandboxFS:
    def __init__(self, resolve_rpc, session_id: str, require_file_user=None, *, sandbox=None) -> None:
        # resolve_rpc is an async callable returning the data-plane rpc; it is
        # resolved per call so fs picks up a data plane bootstrapped after init.
        self._resolve_rpc = resolve_rpc
        self._session_id = session_id
        self._sandbox = sandbox
        self._options = getattr(sandbox._client, "_upload_options", UploadOptions()) if sandbox else UploadOptions()
        # Refuses a named user before a call when the host would act as the session user; absent in bare tests.
        self._require_file_user = require_file_user
        # Set once this sandbox refused a parallel write, so later large writes use one stream.
        self._parallel_writes_unavailable = False

    async def _file_rpc(self, user: str | None):
        if user and self._require_file_user is not None:
            rpc = await self._require_file_user(user)
            if rpc is not None:
                return rpc
        return await self._resolve_rpc()

    async def _upload_stat(self, rpc, request):
        stat = getattr(rpc, "stat", None)
        if stat is None:
            return pb.StatResponse()
        progress = UploadProgress(self._options)
        for attempt in range(self._options.retries + 1):
            try:
                return await progress.wait_async(stat(request))
            except Exception as err:
                if attempt == self._options.retries or not retryable(err):
                    return stat_fallback(err)
                await asyncio.sleep(retry_delay(attempt))

    async def _check_expiry(self, err):
        if not should_refresh_expiry(self._sandbox, err):
            return
        rpc = self._sandbox._client._rpc
        request = pb.GetSessionRequest(session_id=self._session_id)
        try:
            response = await UploadProgress(self._options, refresh=True).wait_async(rpc.get_session(request))
            latest = sandbox_info(response.session)
        except Exception as refresh_err:
            # Only a missing session proves the expiry.
            if not isinstance(map_rpc_error(refresh_err), SessionNotFoundError):
                return
            latest = None
        raise_if_expired(self._sandbox, err, latest)

    async def write_bytes(self, path: str, data: bytes, *, user: str | None = None) -> None:
        """Write content as the session user or a named user. Files above 32 MiB use streaming."""
        user = user or ""
        try:
            if len(data) <= MAX_UNARY_FILE_BYTES:
                request = pb.WriteFileRequest(session_id=self._session_id, path=path, content=data, user=user)
                rpc = await self._file_rpc(user)
                progress = UploadProgress(self._options)
                progress.advance(unacked=len(data))
                resp = await progress.wait_async(rpc.write_file(request))
                ensure_full_write(path, len(data), resp.size_bytes)
                return
            request = pb.StatRequest(session_id=self._session_id, path=path, user=user)
            rpc = await self._file_rpc(user)
            resp = await self._upload_stat(rpc, request)
            mode, parallel = _large_write_target(resp)
            resumable = getattr(resp, "supports_resumable_file_writes", False)
            if not user and (resumable or parallel and not self._parallel_writes_unavailable):
                outcome = await _write_parallel(rpc, self._session_id, path, data, mode, self._options, resumable)
                if outcome == "written":
                    return
                if outcome == "unsupported":
                    self._parallel_writes_unavailable = True
            await _stream_write(
                rpc, self._session_id, path, _write_chunks(data), mode=mode, user=user, options=self._options, buffered=True,
            )
        except Exception as err:
            await self._check_expiry(err)
            mapped = map_write_error(err)
            if mapped is err:
                raise
            raise mapped from err

    async def write_text(self, path: str, text: str, *, encoding: str = "utf-8", user: str | None = None) -> None:
        await self.write_bytes(path, text.encode(encoding), user=user)

    async def read_bytes(self, path: str, *, user: str | None = None) -> bytes:
        """Read a file as ``user`` (the session's default user when omitted); above 32 MiB it is read over ``read_stream``."""
        user = user or ""
        try:
            req = pb.ReadFileRequest(session_id=self._session_id, path=path, user=user)
            rpc = await self._file_rpc(user)
            resp = await rpc.read_file(req)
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
        req = pb.ReadFileStreamRequest(
            session_id=self._session_id,
            path=path,
            offset=offset,
            length=length,
            chunk_bytes=chunk_bytes,
            user=user or "",
        )
        try:
            rpc = await self._file_rpc(user)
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
        # Reject invalid input before a paused sandbox resumes for it.
        pb.WriteFileStreamStart(
            session_id=self._session_id, path=path, mode=mode, truncate=truncate,
            sync=sync, privileged=privileged, user=user or "",
        )
        try:
            rpc = await self._file_rpc(user)
            if truncate and not user and not privileged:
                stat = await self._upload_stat(rpc, pb.StatRequest(session_id=self._session_id, path=path))
                resumable = getattr(stat, "supports_resumable_file_writes", False)
            else:
                resumable = False
            if not resumable:
                await _stream_write(
                    rpc, self._session_id, path, chunks, mode=mode, truncate=truncate, sync=sync,
                    privileged=privileged, user=user or "", options=self._options,
                )
                return
            await self._stream_parts(rpc, path, chunks, mode=mode, sync=sync)
        except SourceError as err:
            if isinstance(err.error, SandboxError):
                raise err.error
            raise SandboxError(str(err.error)) from err.error
        except SandboxError as err:
            await self._check_expiry(err)
            raise

    async def _stream_parts(self, rpc, path: str, chunks, *, mode: int, sync: bool) -> None:
        upload_id = uuid.uuid4().hex
        offset = 0
        shared = UploadProgress(self._options)
        parts = _parts(chunks)
        source = None
        lanes = None
        sending = set()

        async def send(lane, data, offset, finish):
            await _write_part(
                lane, self._session_id, path, data, mode=mode, sync=sync, options=self._options,
                part=(upload_id, offset, 0), finish=finish, shared=shared,
            )

        async def settle(*source):
            done, _ = await asyncio.wait([*source, *sending], return_when=asyncio.FIRST_COMPLETED)
            for part in done.intersection(sending):
                sending.remove(part)
                part.result()

        try:
            while True:
                source = asyncio.ensure_future(anext(parts, None))
                # Only the parts in flight are timed while the caller's source is awaited.
                while not source.done():
                    await settle(source)
                data = source.result() or b""
                if len(data) < STREAM_PART_BYTES:
                    while sending:
                        await settle()
                    await send(rpc, data, offset, True)
                    return
                lanes = lanes or _lanes(rpc, STREAM_LANES)
                lane = lanes[offset // STREAM_PART_BYTES % len(lanes)]
                sending.add(asyncio.create_task(send(lane, data, offset, False)))
                while len(sending) >= STREAM_PART_BUFFERS - 1:
                    await settle()
                offset += len(data)
        finally:
            running = [task for task in (source, *sending) if task is not None and not task.done()]
            for task in running:
                task.cancel()
            await asyncio.gather(*running, return_exceptions=True)
            await parts.aclose()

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
        try:
            req = pb.StatRequest(session_id=self._session_id, path=path, user=user or "")
            rpc = await self._file_rpc(user)
            resp = await rpc.stat(req)
        except Exception as err:
            raise map_rpc_error(err) from err
        if not resp.exists:
            raise FileNotFoundError(f"no such file or directory: {path}")
        return file_info(path, resp)

    async def mkdir(self, path: str, *, recursive: bool = True, mode: int = 0o755, user: str | None = None) -> None:
        try:
            req = pb.MkdirRequest(session_id=self._session_id, path=path, recursive=recursive, mode=mode, user=user or "")
            rpc = await self._file_rpc(user)
            await rpc.mkdir(req)
        except Exception as err:
            raise map_rpc_error(err) from err

    async def remove(self, path: str, *, recursive: bool = True, user: str | None = None) -> None:
        try:
            req = pb.RemoveRequest(session_id=self._session_id, path=path, recursive=recursive, user=user or "")
            rpc = await self._file_rpc(user)
            await rpc.remove(req)
        except Exception as err:
            raise map_rpc_error(err) from err

    async def list(self, path: str, *, include_hidden: bool = False, user: str | None = None) -> list[FileInfo]:
        try:
            req = pb.ListRequest(session_id=self._session_id, path=path, include_hidden=include_hidden, user=user or "")
            rpc = await self._file_rpc(user)
            resp = await rpc.list(req)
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
