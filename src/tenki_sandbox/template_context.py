"""Local build contexts: deterministic archives of a directory uploaded for template copy steps."""

from __future__ import annotations

import gzip
import hashlib
import os
import posixpath
import re
import stat
import tarfile
from collections.abc import Sequence
from dataclasses import dataclass
from typing import IO, NamedTuple

from ._pb import template_pb

# Every archived entry gets this mtime, so the archive hash depends only on content.
_CONTEXT_EPOCH = 946684800


def _string_tuple(value: Sequence[str], field: str) -> tuple[str, ...]:
    if isinstance(value, (str, bytes)):
        raise TypeError(f"LocalContext.{field} must be a sequence of strings, not a string")
    return tuple(str(item) for item in value)


@dataclass(frozen=True)
class LocalContext:
    """A directory on this machine uploaded as the build context that copy steps read from.

    ``dir`` is the context root (``None`` means the current directory). ``paths``
    limits the archive to these context-relative paths; empty means the copy step
    sources, or the whole directory for ``templates.upload_context``. ``ignore``
    adds ``.dockerignore``-style rules after the directory's ``.dockerignore`` and
    ``.luxorignore``.
    """

    dir: str | os.PathLike[str] | None = None
    paths: Sequence[str] = ()
    ignore: Sequence[str] = ()

    def __post_init__(self) -> None:
        object.__setattr__(self, "paths", _string_tuple(self.paths, "paths"))
        object.__setattr__(self, "ignore", _string_tuple(self.ignore, "ignore"))


def _to_slash(value: str) -> str:
    return value.replace(os.sep, "/") if os.sep != "/" else value


def _clean(value: str) -> str:
    """Go's path.Clean: posixpath.normpath keeps a leading ``//``, Go does not."""
    cleaned = posixpath.normpath(value)
    if cleaned.startswith("//"):
        cleaned = "/" + cleaned.lstrip("/")
    return cleaned


def _parent(name: str) -> str:
    return posixpath.dirname(name) or "."


def context_relative_path_violation(path: str) -> str:
    if path == "":
        return "path is required"
    if path.startswith("/"):
        return "path must be relative to the build context"
    if any(part == ".." for part in path.split("/")):
        return "path cannot traverse above the build context"
    return ""


class _IgnoreRule(NamedTuple):
    pattern: re.Pattern[str]
    negate: bool


class _IgnoreMatcher:
    """Compiles .dockerignore rules: ``#`` comments, ``*``, ``?``, ``**``, character classes and ``!`` exceptions,
    where the last matching rule wins and a rule matching a directory covers everything below it."""

    def __init__(self, lines: Sequence[str]) -> None:
        self.rules: list[_IgnoreRule] = []
        self.has_negations = False
        for line in lines:
            rule = line.strip()
            if not rule or rule.startswith("#"):
                continue
            negate = rule.startswith("!")
            if negate:
                rule = rule[1:].strip()
            if not rule:
                continue
            rule = _clean(_to_slash(rule))
            if len(rule) > 1 and rule.startswith("/"):
                rule = rule[1:]
            try:
                pattern = re.compile(_ignore_pattern_regexp(rule))
            except re.error as err:
                raise ValueError(f"invalid ignore rule {line!r}: {err}") from err
            self.rules.append(_IgnoreRule(pattern, negate))
            self.has_negations = self.has_negations or negate

    def excludes(self, name: str) -> bool:
        # Inherit only rules that took effect while walking the parent directories.
        matched = [False] * len(self.rules)
        excluded = False
        prefix = ""
        for part in name.split("/"):
            prefix = f"{prefix}/{part}" if prefix else part
            excluded = False
            for i, rule in enumerate(self.rules):
                if matched[i] or (rule.negate == excluded and rule.pattern.match(prefix)):
                    matched[i] = True
                    excluded = not rule.negate
        return excluded


def _ignore_pattern_regexp(rule: str) -> str:
    out = ["^"]
    in_class = False
    i = 0
    while i < len(rule):
        ch = rule[i]
        if in_class:
            if ch == "]":
                in_class = False
            if ch == "\\" and i + 1 < len(rule):
                i += 1
                out.append(re.escape(rule[i]))
            elif ch in "[&~|":
                # Literal in RE2 classes; Python reads doubled ones as set operations.
                out.append("\\" + ch)
            else:
                out.append(ch)
        elif ch == "[":
            in_class = True
            out.append(ch)
        elif ch == "*" and i + 1 < len(rule) and rule[i + 1] == "*":
            i += 1
            if i + 1 < len(rule) and rule[i + 1] == "/":
                i += 1
            out.append(".*" if i + 1 >= len(rule) else "(.*/)?")
        elif ch == "*":
            out.append("[^/]*")
        elif ch == "?":
            out.append("[^/]")
        elif ch == "\\" and i + 1 < len(rule):
            i += 1
            out.append(re.escape(rule[i]))
        else:
            out.append(re.escape(ch))
        i += 1
    out.append(r"\Z")
    return "".join(out)


def _read_ignore_file(path: str) -> list[str]:
    try:
        with open(path, encoding="utf-8", errors="surrogateescape") as file:
            return [line.rstrip("\r") for line in file.read().split("\n")]
    except FileNotFoundError:
        return []


class _ContextEntry(NamedTuple):
    name: str
    source: str
    kind: str  # "dir", "file" or "symlink"
    mode: int
    size: int
    link: str


def _collect_context_entries(local: LocalContext) -> tuple[str, list[_ContextEntry]]:
    root = os.path.abspath(os.fspath(local.dir) if local.dir else ".")
    if not os.path.isdir(root):
        raise ValueError(f"build context {root} is not a directory")
    root = os.path.realpath(root)
    rules: list[str] = []
    for name in (".dockerignore", ".luxorignore"):
        rules.extend(_read_ignore_file(os.path.join(root, name)))
    matcher = _IgnoreMatcher([*rules, *local.ignore])

    entries: dict[str, _ContextEntry] = {}
    for raw in local.paths:
        src = _clean(_to_slash(raw.strip()))
        message = context_relative_path_violation(src)
        if message:
            raise ValueError(f"copy source {raw!r}: {message}")
        before = len(entries)
        _walk_context_source(root, src, matcher, entries)
        if len(entries) == before and not _context_has_path(entries, src):
            raise ValueError(f"copy source {raw!r} matches no files in {root} after ignore rules")
    return root, sorted(entries.values(), key=lambda entry: os.fsencode(entry.name))


def _context_has_path(entries: dict[str, _ContextEntry], src: str) -> bool:
    if src == ".":
        return len(entries) > 0
    return src in entries


def _walk_context_source(
    root: str, src: str, matcher: _IgnoreMatcher, entries: dict[str, _ContextEntry]
) -> None:
    start = os.path.join(root, *src.split("/"))
    try:
        start_info = os.lstat(start)
    except OSError:
        raise ValueError(f"copy source {src!r} is not in the build context {root}") from None
    # The walk never follows links, but opening start follows any link among its parent directories.
    if src != "." and not _is_within(root, os.path.realpath(os.path.dirname(start))):
        raise ValueError(f"copy source {src!r} goes through a symlink that points outside the build context")
    stack = [(start, src, start_info)]
    while stack:
        abs_path, name, info = stack.pop()
        is_dir = stat.S_ISDIR(info.st_mode)
        if name != "." and matcher.excludes(name):
            if is_dir and matcher.has_negations:
                _push_children(stack, abs_path, name)
            continue
        if name != ".":
            entry = _context_entry(name, abs_path, info)
            if entry is not None:
                ancestor = _parent(name)
                while ancestor != ".":
                    if ancestor not in entries:
                        entries[ancestor] = _ContextEntry(ancestor, "", "dir", 0, 0, "")
                    ancestor = _parent(ancestor)
                entries[name] = entry
        if is_dir:
            _push_children(stack, abs_path, name)


def _push_children(stack: list, abs_path: str, name: str) -> None:
    for child in sorted(os.listdir(abs_path), reverse=True):
        child_abs = os.path.join(abs_path, child)
        child_name = child if name == "." else f"{name}/{child}"
        stack.append((child_abs, child_name, os.lstat(child_abs)))


def _context_entry(name: str, abs_path: str, info: os.stat_result) -> _ContextEntry | None:
    mode = info.st_mode
    if stat.S_ISDIR(mode):
        return _ContextEntry(name, abs_path, "dir", mode, 0, "")
    if stat.S_ISLNK(mode):
        link = os.readlink(abs_path)
        target = _to_slash(link)
        if posixpath.isabs(target) or _escapes_context(posixpath.join(_parent(name), target)):
            raise ValueError(f"symlink {name} points outside the build context")
        return _ContextEntry(name, abs_path, "symlink", mode, 0, link)
    if stat.S_ISREG(mode):
        return _ContextEntry(name, abs_path, "file", mode, info.st_size, "")
    return None


def _escapes_context(name: str) -> bool:
    name = _clean(name)
    return name == ".." or name.startswith("../")


def _is_within(root: str, path: str) -> bool:
    try:
        return os.path.commonpath([root, path]) == root
    except ValueError:  # Different Windows drives.
        return False


class _ArchiveSink:
    def __init__(self, out: IO[bytes]) -> None:
        self._out = out
        self.hash = hashlib.sha256()
        self.size = 0

    def write(self, data) -> int:
        self._out.write(data)
        self.hash.update(data)
        self.size += len(data)
        return len(data)

    def flush(self) -> None:
        self._out.flush()


def write_context_archive(out: IO[bytes], local: LocalContext) -> tuple[str, int]:
    """Write a gzip tar of the context to ``out`` and return its SHA-256 and size.

    Entries are sorted with fixed owners, mtimes and modes, so the same files
    always produce the same archive.
    """
    root, entries = _collect_context_entries(local)
    sink = _ArchiveSink(out)
    with gzip.GzipFile(filename="", mode="wb", fileobj=sink, compresslevel=6, mtime=0) as gz:
        with tarfile.TarFile(
            fileobj=gz,
            mode="w",
            format=tarfile.PAX_FORMAT,
            encoding="utf-8",
            errors="surrogateescape",
        ) as archive:
            for entry in entries:
                _write_context_entry(archive, root, entry)
    return sink.hash.hexdigest(), sink.size


def _open_context_file(root: str, entry: _ContextEntry) -> IO[bytes]:
    """Check the file after opening it, because a directory on its path can become a link after the walk."""
    file = open(entry.source, "rb")
    try:
        resolved = os.path.realpath(entry.source)
        if _is_within(root, resolved) and os.path.samestat(os.fstat(file.fileno()), os.lstat(resolved)):
            return file
    except OSError:
        pass
    file.close()
    raise ValueError(
        f"archive {entry.name}: it changed while the build context was read, "
        "or it is now outside the build context"
    )


def _write_context_entry(archive: tarfile.TarFile, root: str, entry: _ContextEntry) -> None:
    info = tarfile.TarInfo(entry.name)
    info.mtime = _CONTEXT_EPOCH
    info.uid = info.gid = 0
    info.uname = info.gname = ""
    if entry.kind == "dir":
        info.type, info.mode = tarfile.DIRTYPE, 0o755
        archive.addfile(info)
        return
    if entry.kind == "symlink":
        info.type, info.linkname, info.mode = tarfile.SYMTYPE, entry.link, 0o777
        archive.addfile(info)
        return
    info.type, info.size = tarfile.REGTYPE, entry.size
    info.mode = 0o755 if entry.mode & 0o111 else 0o644
    with _open_context_file(root, entry) as file:
        try:
            archive.addfile(info, file)
        except OSError as err:
            raise OSError(f"archive {entry.name} changed while it was read: {err}") from err


def is_not_found(err: BaseException) -> bool:
    # Transports raise map_rpc_error(err) from err, so the status may sit on the __cause__ chain.
    seen: set[int] = set()
    source: BaseException | None = err
    while source is not None and id(source) not in seen:
        seen.add(id(source))
        code_fn = getattr(source, "code", None)
        if callable(code_fn):
            try:
                code = code_fn()
            except Exception:
                code = None
            if getattr(code, "name", str(code)) == "NOT_FOUND":
                return True
        source = source.__cause__
    return False


def read_part(file: IO[bytes], part_number: int, part_size: int) -> bytes:
    file.seek((part_number - 1) * part_size)
    data = file.read(part_size)
    if not data:
        raise OSError(f"read build context archive: part {part_number} is past the end")
    return data


def get_context_request(workspace_id: str, sha256: str):
    return template_pb.GetTemplateContextRequest(workspace_id=workspace_id, sha256=sha256)


def dockerfile_of(spec):
    """The spec's Dockerfile, which an upload begin carries so the server can refuse it before any byte is sent."""
    proto = spec.to_proto()
    return proto.dockerfile if proto.HasField("dockerfile") else None


def begin_upload_request(workspace_id: str, sha256: str, size: int, dockerfile=None):
    req = template_pb.BeginTemplateContextUploadRequest(
        workspace_id=workspace_id, sha256=sha256, size_bytes=size
    )
    if dockerfile is not None:
        req.dockerfile.CopyFrom(dockerfile)
    return req


def upload_part_request(workspace_id: str, sha256: str, upload_id: str, part_number: int, data: bytes):
    return template_pb.UploadTemplateContextPartRequest(
        workspace_id=workspace_id,
        sha256=sha256,
        upload_id=upload_id,
        part_number=part_number,
        data=data,
    )


def complete_upload_request(workspace_id: str, sha256: str, upload_id: str):
    return template_pb.CompleteTemplateContextUploadRequest(
        workspace_id=workspace_id, sha256=sha256, upload_id=upload_id
    )
