import io
import os
import tarfile

import pytest

from tenki_sandbox import AsyncClient, Client, LocalContext, TemplateSpec
from tenki_sandbox._pb import template_pb
from tenki_sandbox.errors import InvalidArgumentError, PermissionDeniedError, TemplateSpecValidationError
from tenki_sandbox.template_context import (
    _CONTEXT_EPOCH,
    _IgnoreMatcher,
    write_context_archive,
)

TEMPLATE_ID = "01900000-0000-7000-8000-000000000001"
WORKSPACE_ID = "01900000-0000-7000-8000-0000000000aa"


class FakeRPCError(Exception):
    def __init__(self, code_name: str):
        super().__init__(code_name)
        self._code_name = code_name

    def code(self):
        return type("Code", (), {"name": self._code_name})()

    def details(self):
        return self._code_name


def write_context_files(root, files):
    for name, body in files.items():
        path = root / name
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(body)
    return root


def archive_context(local):
    out = io.BytesIO()
    digest, size = write_context_archive(out, local)
    assert size == len(out.getvalue())
    return digest, out.getvalue()


def archive_names(data):
    names = []
    with tarfile.open(fileobj=io.BytesIO(data), mode="r:gz") as archive:
        for member in archive.getmembers():
            assert (member.uid, member.gid, member.uname, member.gname) == (0, 0, "", "")
            assert member.mtime == _CONTEXT_EPOCH
            names.append(member.name + ("/" if member.isdir() else ""))
    return names


def test_archive_hash_is_stable(tmp_path):
    write_context_files(tmp_path, {"app/index.js": "console.log(1)\n", "app/lib/util.js": "x\n"})
    local = LocalContext(dir=tmp_path, paths=["./app"])
    first, _ = archive_context(local)

    later = os.stat(tmp_path / "app/index.js").st_mtime + 3600
    os.utime(tmp_path / "app/index.js", (later, later))
    os.chmod(tmp_path / "app/lib/util.js", 0o600)
    second, _ = archive_context(local)
    assert second == first, "hash changed with only mtimes and permissions"

    (tmp_path / "app/index.js").write_text("console.log(2)\n")
    changed, _ = archive_context(local)
    assert changed != first


def test_archive_normalizes_modes_and_keeps_symlinks(tmp_path):
    write_context_files(tmp_path, {"app/run.sh": "#!/bin/sh\n", "app/data.txt": "d"})
    os.chmod(tmp_path / "app/run.sh", 0o700)
    os.symlink("data.txt", tmp_path / "app/link")
    _, data = archive_context(LocalContext(dir=tmp_path, paths=["app"]))
    with tarfile.open(fileobj=io.BytesIO(data), mode="r:gz") as archive:
        members = {member.name: member for member in archive.getmembers()}
    assert members["app"].isdir() and members["app"].mode == 0o755
    assert members["app/run.sh"].mode == 0o755
    assert members["app/data.txt"].mode == 0o644
    assert members["app/link"].issym() and members["app/link"].linkname == "data.txt"
    assert members["app/link"].mode == 0o777


def test_archive_honours_ignore_files(tmp_path):
    write_context_files(
        tmp_path,
        {
            ".dockerignore": "# comment\napp/secret.txt\n!app\n**/*.log\n**/node_modules\napp/build\n!app/build/keep.txt\n",
            ".luxorignore": "app/notes.md\n",
            "app/index.js": "1",
            "app/secret.txt": "s",
            "app/notes.md": "n",
            "app/debug.log": "l",
            "app/node_modules/x/index.js": "m",
            "app/build/out.js": "o",
            "app/build/keep.txt": "k",
            "app/deep/node_modules/y.js": "m",
            "app/deep/ok.js": "ok",
            "outside/not-a-copy-source.js": "x",
        },
    )
    _, data = archive_context(
        LocalContext(dir=tmp_path, paths=["app"], ignore=["app/deep/ok.js", "!app/deep/ok.js"])
    )
    assert archive_names(data) == [
        "app/",
        "app/build/",
        "app/build/keep.txt",
        "app/deep/",
        "app/deep/ok.js",
        "app/index.js",
    ]


@pytest.mark.parametrize(
    ("rules", "name", "want"),
    [
        (["*.md"], "README.md", True),
        (["*.md"], "docs/README.md", False),
        (["**/*.md"], "docs/README.md", True),
        (["/docs"], "docs/a/b.txt", True),
        (["docs/*/b.txt"], "docs/a/b.txt", True),
        (["f?o"], "foo", True),
        (["[a-c].txt"], "b.txt", True),
        (["[^a-c].txt"], "b.txt", False),
        (["*", "!keep"], "keep", False),
        (["*", "!keep", "keep"], "keep", True),
        (["app/secret.txt", "!app"], "app/secret.txt", True),
        (["*", "!app"], "app/deep/file.txt", False),
        (["*", "!app", "app/secret.txt"], "app/secret.txt", True),
        (["app/secret.txt", "!app/secret.txt"], "app/secret.txt", False),
        (["a.b"], "axb", False),
    ],
)
def test_ignore_matcher_follows_dockerignore_rules(rules, name, want):
    assert _IgnoreMatcher(rules).excludes(name) is want


@pytest.mark.parametrize(
    "paths",
    [["app"], ["nothing"], ["app/ignored.js"], ["../app"], ["/app"]],
    ids=["escaping symlink", "missing source", "ignored source", "parent traversal", "absolute"],
)
def test_archive_rejects_unsafe_or_missing_sources(tmp_path, paths):
    write_context_files(
        tmp_path, {"app/index.js": "1", ".dockerignore": "app/ignored.js\n", "app/ignored.js": "i"}
    )
    os.symlink("../../etc/passwd", tmp_path / "app/escape")
    with pytest.raises(ValueError):
        write_context_archive(io.BytesIO(), LocalContext(dir=tmp_path, paths=paths))


def test_archive_rejects_absolute_symlink(tmp_path):
    write_context_files(tmp_path, {"app/index.js": "1"})
    os.symlink("/etc/passwd", tmp_path / "app/abs")
    with pytest.raises(ValueError, match="outside the build context"):
        write_context_archive(io.BytesIO(), LocalContext(dir=tmp_path, paths=["app"]))


@pytest.fixture
def linked_context(tmp_path):
    outside = write_context_files(tmp_path / "outside", {"secret.txt": "secret", "sub/secret.txt": "secret"})
    write_context_files(tmp_path / "context-sibling", {"secret.txt": "secret"})
    root = write_context_files(
        tmp_path / "context", {"data/file.txt": "f", "data/sub/deep.txt": "d", "a/b/keep.txt": "k"}
    )
    for name, target in {
        "absolute": outside,
        "relative": "../outside",
        "chain": "hop",
        "hop": "relative",
        "a/nested": outside,
        "a/up": "b/../../..",
        "file": outside / "secret.txt",
        "sibling": "../context-sibling",
        "inside": "data",
        "inside-chain": "inside",
        "a/inside-up": "../data",
        "inside-abs": root / "data",
        "data/file-ref": "file.txt",
        "../context-link": root,
    }.items():
        os.symlink(target, root / name)
    return root


@pytest.mark.parametrize(
    "source",
    [
        "absolute/secret.txt",
        "absolute/sub",
        "relative/secret.txt",
        "chain/secret.txt",
        "a/nested/secret.txt",
        "a/up/outside/secret.txt",
        "file",
        "absolute",
        "sibling/secret.txt",
    ],
)
def test_archive_rejects_links_out_of_the_context(linked_context, source):
    with pytest.raises(ValueError, match="outside the build context"):
        write_context_archive(io.BytesIO(), LocalContext(dir=linked_context, paths=[source]))


@pytest.mark.parametrize("root", [".", "../context-link"])
@pytest.mark.parametrize(
    ("source", "want"),
    [
        ("inside/file.txt", ["inside/", "inside/file.txt"]),
        ("inside/sub", ["inside/", "inside/sub/", "inside/sub/deep.txt"]),
        ("inside-chain/file.txt", ["inside-chain/", "inside-chain/file.txt"]),
        ("a/inside-up/file.txt", ["a/", "a/inside-up/", "a/inside-up/file.txt"]),
        ("inside-abs/file.txt", ["inside-abs/", "inside-abs/file.txt"]),
        ("inside", ["inside"]),
        ("data", ["data/", "data/file-ref", "data/file.txt", "data/sub/", "data/sub/deep.txt"]),
    ],
)
def test_archive_follows_parent_links_inside_the_context(linked_context, root, source, want):
    _, data = archive_context(LocalContext(dir=linked_context / root, paths=[source]))
    assert archive_names(data) == want


def test_archive_accepts_a_linked_context_root(linked_context):
    _, data = archive_context(
        LocalContext(dir=linked_context / "../context-link", paths=["."], ignore=["*", "!data"])
    )
    assert archive_names(data) == ["data/", "data/file-ref", "data/file.txt", "data/sub/", "data/sub/deep.txt"]


@pytest.mark.parametrize("swapped", ["data", "data/z.txt"])
def test_archive_rejects_a_path_that_becomes_a_link_during_the_upload(tmp_path, swapped):
    outside = write_context_files(tmp_path / "outside", {"data/a.bin": "secret", "data/z.txt": "secret"})
    root = write_context_files(tmp_path / "context", {"data/z.txt": "public"})
    (root / "data/a.bin").write_bytes(os.urandom(1 << 20))

    class SwappingWriter(io.BytesIO):
        def write(self, data):
            if len(data) > 1024 and not (root / swapped).is_symlink():
                (root / swapped).rename(root / "moved")
                (root / swapped).symlink_to(outside / swapped)
            return super().write(data)

    with pytest.raises(ValueError, match="outside the build context"):
        write_context_archive(SwappingWriter(), LocalContext(dir=root, paths=["data"]))


def test_copy_without_context_uses_the_local_directory():
    spec = TemplateSpec().from_container_image("node:22").copy("./app", "/app")
    spec.validate()
    assert spec.local_context_to_upload() == LocalContext(paths=("./app",))
    git = spec.with_git_context("https://github.com/acme/app", "main")
    assert git.local_context_to_upload() is None, "a Git context must not upload the local directory"
    uploaded = spec.with_uploaded_context("a" * 64)
    assert uploaded.local_context_to_upload() is None, "an uploaded context must not upload again"
    uploaded.validate()
    assert uploaded.to_dict()["context"] == {"source": {"upload": {"sha256": "a" * 64}}}
    with pytest.raises(TemplateSpecValidationError, match="context.source.upload.sha256"):
        spec.with_uploaded_context("nope").validate()


def test_local_context_survives_builder_calls_and_git_clears_it(tmp_path):
    local = LocalContext(dir=tmp_path, ignore=["*.log"])
    spec = (
        TemplateSpec()
        .with_git_context("https://github.com/acme/app", "main")
        .with_local_context(local)
        .copy("src", "/app")
    )
    assert not spec.to_proto().HasField("context")
    assert spec.local_context_to_upload() == LocalContext(dir=tmp_path, paths=("src",), ignore=("*.log",))
    assert spec.with_git_context("https://github.com/acme/app", "main").local_context_to_upload() is None
    assert TemplateSpec().local_context_to_upload() is None


class ContextUploadRPC:
    def __init__(self):
        self.stored = {}
        self.pending = b""
        self.parts = 0
        self.calls = []
        self.created = []

    def get_template_context(self, req):
        self.calls.append(("get_template_context", req))
        if req.sha256 not in self.stored:
            raise FakeRPCError("NOT_FOUND")
        return template_pb.GetTemplateContextResponse(
            context=template_pb.TemplateContextArchive(sha256=req.sha256, workspace_id=req.workspace_id)
        )

    def begin_template_context_upload(self, req):
        self.calls.append(("begin_template_context_upload", req))
        self.pending = b""
        part_size = 64
        return template_pb.BeginTemplateContextUploadResponse(
            upload_id="upload-1",
            part_size_bytes=part_size,
            part_count=(req.size_bytes + part_size - 1) // part_size,
        )

    def upload_template_context_part(self, req):
        self.calls.append(("upload_template_context_part", req))
        assert req.part_number == len(self.pending) // 64 + 1
        self.parts += 1
        self.pending += req.data
        return template_pb.UploadTemplateContextPartResponse()

    def complete_template_context_upload(self, req):
        self.calls.append(("complete_template_context_upload", req))
        self.stored[req.sha256] = self.pending
        return template_pb.CompleteTemplateContextUploadResponse(
            context=template_pb.TemplateContextArchive(sha256=req.sha256, size_bytes=len(self.pending))
        )

    def create_template(self, req):
        self.created.append(req)
        return template_pb.CreateTemplateResponse(template=template_pb.Template(id=TEMPLATE_ID))

    def update_template(self, req):
        self.created.append(req)
        return template_pb.UpdateTemplateResponse(template=template_pb.Template(id=TEMPLATE_ID))

    def get_template(self, req):
        self.calls.append(("get_template", req))
        return template_pb.GetTemplateResponse(
            template=template_pb.Template(id=req.template_id, workspace_id=WORKSPACE_ID)
        )


class AsyncContextUploadRPC(ContextUploadRPC):
    def __init__(self):
        super().__init__()
        for name in (
            "get_template_context",
            "begin_template_context_upload",
            "upload_template_context_part",
            "complete_template_context_upload",
            "create_template",
            "update_template",
            "get_template",
        ):
            sync_method = getattr(ContextUploadRPC, name)

            async def call(req, _m=sync_method):
                return _m(self, req)

            setattr(self, name, call)


def _local_spec(root):
    write_context_files(root, {"app/index.js": "console.log(1)\n" * 50, "app/README.md": "hi"})
    return (
        TemplateSpec()
        .from_container_image("node:22")
        .copy("./app", "/app")
        .with_local_context(LocalContext(dir=root))
    )


def _assert_uploaded_once(rpc, first_parts):
    assert first_parts >= 2, f"expected a multi-part upload, got {first_parts} parts"
    assert len(rpc.stored) == 1 and rpc.parts == first_parts, "second create uploaded again"
    ((digest, data),) = rpc.stored.items()
    assert [req.builder_spec.context.source.upload.sha256 for req in rpc.created] == [digest, digest]
    names = archive_names(data)
    assert names == sorted(names) and len(names) == 3


@pytest.mark.parametrize("op", ["COPY", "ADD"])
def test_imported_dockerfile_requires_context_before_submission(tmp_path, op):
    rpc = ContextUploadRPC()
    templates = Client(rpc=rpc).templates
    (tmp_path / "app").write_text("hello")
    path = tmp_path / "Dockerfile"
    path.write_text(f"FROM alpine\n{op} app /app\n")
    original = TemplateSpec().from_dockerfile(str(path))
    assert str(tmp_path) not in original.to_json()
    for spec in (
        TemplateSpec.from_json(original.to_json()),
        TemplateSpec.from_dict(original.to_dict()),
        TemplateSpec.from_proto(original.to_proto()),
    ):
        spec.validate()
        assert spec.local_context_to_upload() is None
        with pytest.raises(TemplateSpecValidationError, match="with_local_context"):
            templates.create(name="app", spec=spec)
        with pytest.raises(TemplateSpecValidationError, match="with_uploaded_context"):
            templates.update(TEMPLATE_ID, spec=spec)
    assert rpc.calls == rpc.created == []

    templates.create(name="app", spec=spec.with_local_context(LocalContext(dir=tmp_path)))
    digest = rpc.created[0].builder_spec.context.source.upload.sha256
    assert "app" in archive_names(rpc.stored[digest])
    rpc.calls.clear()
    uploaded = TemplateSpec.from_json(spec.with_uploaded_context(digest).to_json())
    templates.update(TEMPLATE_ID, spec=uploaded)
    assert rpc.calls == []
    assert rpc.created[1].builder_spec == uploaded.to_proto()


async def test_async_imported_dockerfile_requires_context_before_submission():
    rpc = AsyncContextUploadRPC()
    templates = AsyncClient(rpc=rpc).templates
    spec = TemplateSpec.from_json(TemplateSpec().from_dockerfile("FROM alpine\nCOPY . /app\n").to_json())
    with pytest.raises(TemplateSpecValidationError, match="with_local_context"):
        await templates.create(name="app", spec=spec)
    with pytest.raises(TemplateSpecValidationError, match="with_uploaded_context"):
        await templates.update(TEMPLATE_ID, spec=spec)
    assert rpc.calls == rpc.created == []


def test_local_context_without_sources_skips_create_and_update_uploads(tmp_path):
    rpc = ContextUploadRPC()
    templates = Client(rpc=rpc).templates
    spec = TemplateSpec().from_container_image("node:22").with_local_context(LocalContext(dir=tmp_path))

    templates.create(name="app", spec=spec)
    templates.update(TEMPLATE_ID, spec=spec)

    assert rpc.calls == []
    assert [req.builder_spec for req in rpc.created] == [spec.to_proto(), spec.to_proto()]


async def test_async_local_context_without_sources_skips_create_and_update_uploads(tmp_path):
    rpc = AsyncContextUploadRPC()
    templates = AsyncClient(rpc=rpc).templates
    spec = TemplateSpec().from_container_image("node:22").with_local_context(LocalContext(dir=tmp_path))

    await templates.create(name="app", spec=spec)
    await templates.update(TEMPLATE_ID, spec=spec)

    assert rpc.calls == []
    assert [req.builder_spec for req in rpc.created] == [spec.to_proto(), spec.to_proto()]


def test_local_context_without_copy_steps_uploads_only_explicit_paths(tmp_path):
    write_context_files(tmp_path, {"dist/app": "app", "unrelated": "skip"})
    rpc = ContextUploadRPC()
    local = LocalContext(dir=tmp_path, paths=["dist"])
    spec = TemplateSpec().from_container_image("node:22").with_local_context(local)

    Client(rpc=rpc).templates.create(name="app", spec=spec)

    digest = rpc.created[0].builder_spec.context.source.upload.sha256
    assert archive_names(rpc.stored[digest]) == ["dist/", "dist/app"]


def test_create_template_uploads_the_local_context_once(tmp_path):
    rpc = ContextUploadRPC()
    client = Client(rpc=rpc)
    spec = _local_spec(tmp_path)

    client.templates.create(name="app", spec=spec)
    first_parts = rpc.parts
    client.templates.create(name="app", spec=spec)
    _assert_uploaded_once(rpc, first_parts)


async def test_async_create_template_uploads_the_local_context_once(tmp_path):
    rpc = AsyncContextUploadRPC()
    client = AsyncClient(rpc=rpc)
    spec = _local_spec(tmp_path)

    await client.templates.create(name="app", spec=spec)
    first_parts = rpc.parts
    await client.templates.create(name="app", spec=spec)
    _assert_uploaded_once(rpc, first_parts)


@pytest.mark.parametrize("workspace_id", [None, "ws-explicit"])
def test_update_template_uploads_to_the_template_workspace(tmp_path, workspace_id):
    rpc = ContextUploadRPC()
    Client(rpc=rpc).templates.update(TEMPLATE_ID, workspace_id=workspace_id, spec=_local_spec(tmp_path))
    assert rpc.calls[0][0] == "get_template"
    assert {req.workspace_id for name, req in rpc.calls if name != "get_template"} == {WORKSPACE_ID}
    assert rpc.created[0].builder_spec.context.source.upload.sha256 in rpc.stored


@pytest.mark.parametrize("workspace_id", [None, "ws-explicit"])
async def test_async_update_template_uploads_to_the_template_workspace(tmp_path, workspace_id):
    rpc = AsyncContextUploadRPC()
    await AsyncClient(rpc=rpc).templates.update(
        TEMPLATE_ID, workspace_id=workspace_id, spec=_local_spec(tmp_path)
    )
    assert rpc.calls[0][0] == "get_template"
    assert {req.workspace_id for name, req in rpc.calls if name != "get_template"} == {WORKSPACE_ID}
    assert rpc.created[0].builder_spec.context.source.upload.sha256 in rpc.stored


def test_upload_context_reports_whether_bytes_were_sent(tmp_path):
    write_context_files(tmp_path, {"a.txt": "a", "b/c.txt": "c"})
    rpc = ContextUploadRPC()
    templates = Client(rpc=rpc).templates

    first = templates.upload_context(LocalContext(dir=tmp_path), workspace_id=WORKSPACE_ID)
    again = templates.upload_context(LocalContext(dir=tmp_path), workspace_id=WORKSPACE_ID)

    assert first.uploaded and not again.uploaded
    assert first.sha256 == again.sha256
    names = archive_names(rpc.stored[first.sha256])
    assert names == ["a.txt", "b/", "b/c.txt"]


async def test_async_upload_context_skips_an_archive_begin_already_has(tmp_path):
    write_context_files(tmp_path, {"a.txt": "a"})
    rpc = AsyncContextUploadRPC()

    async def begin(req):
        return template_pb.BeginTemplateContextUploadResponse(
            context=template_pb.TemplateContextArchive(sha256=req.sha256, size_bytes=req.size_bytes)
        )

    rpc.begin_template_context_upload = begin
    archive = await AsyncClient(rpc=rpc).templates.upload_context(LocalContext(dir=tmp_path))
    assert not archive.uploaded and archive.size_bytes > 0 and rpc.parts == 0


def test_upload_context_maps_lookup_errors_other_than_not_found(tmp_path):
    write_context_files(tmp_path, {"a.txt": "a"})
    rpc = ContextUploadRPC()

    def denied(req):
        raise FakeRPCError("PERMISSION_DENIED")

    rpc.get_template_context = denied
    with pytest.raises(PermissionDeniedError):
        Client(rpc=rpc).templates.upload_context(LocalContext(dir=tmp_path))
    assert rpc.parts == 0


class RejectingDockerfileRPC(ContextUploadRPC):
    def begin_template_context_upload(self, req):
        self.calls.append(("begin_template_context_upload", req))
        if req.HasField("dockerfile"):
            raise FakeRPCError("INVALID_ARGUMENT")
        return super().begin_template_context_upload(req)


def test_create_template_sends_the_dockerfile_so_a_rejected_one_uploads_nothing(tmp_path):
    content = "FROM alpine\nONBUILD RUN true\nCOPY . /app\n"
    write_context_files(tmp_path, {"Dockerfile": content, "app.js": "1"})
    rpc = RejectingDockerfileRPC()
    client = Client(rpc=rpc)
    spec = TemplateSpec().from_dockerfile(str(tmp_path / "Dockerfile"), build_args={"A": "1"})

    with pytest.raises(InvalidArgumentError):
        client.templates.create(name="app", spec=spec)

    begins = [req for name, req in rpc.calls if name == "begin_template_context_upload"]
    assert [req.dockerfile.content for req in begins] == [content]
    assert dict(begins[0].dockerfile.build_args) == {"A": "1"}
    assert rpc.parts == 0 and rpc.created == []


@pytest.mark.parametrize("refresh", [False, True])
def test_refresh_uploaded_context_keeps_settings(refresh):
    context = {"source": {"upload": {"sha256": "a" * 64}}, "checkout": {"dest": "/src"}, "ignore": ["private"]}
    spec = TemplateSpec.from_dict({**TemplateSpec().to_dict(), "context": context})
    source = spec.with_local_context(LocalContext(paths=("data",))) if refresh else spec
    updated = source.with_uploaded_context("b" * 64)
    assert updated.to_dict()["context"] == {**context, "source": {"upload": {"sha256": "b" * 64}}}
    assert spec.to_dict()["context"] == context
