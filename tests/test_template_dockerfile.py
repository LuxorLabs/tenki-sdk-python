import json
import os
import stat
from types import SimpleNamespace
from unittest.mock import patch

import pytest

from tenki_sandbox import TemplateSpec
from tenki_sandbox.errors import TemplateSpecValidationError
from tenki_sandbox.template_context import LocalContext


def test_from_dockerfile_path_uploads_its_directory(tmp_path):
    content = "FROM python:3.12-slim\nCOPY requirements.txt .\nRUN pip install -r requirements.txt\n"
    dockerfile = tmp_path / "Dockerfile"
    dockerfile.write_text(content)

    spec = TemplateSpec().from_dockerfile(str(dockerfile), build_args={"PY": "3.12"})
    spec.validate()
    proto = spec.to_proto()
    assert not proto.HasField("base")
    assert proto.dockerfile.content == content
    assert dict(proto.dockerfile.build_args) == {"PY": "3.12"}
    assert spec.local_context_to_upload() == LocalContext(dir=str(tmp_path), paths=(".",))


def test_from_dockerfile_symlink_at_byte_limit_keeps_link_directory(tmp_path):
    target = tmp_path / "target"
    content = "FROM alpine\r\nCOPY . /app\r#"
    content += "é" * ((262144 - len(content.encode())) // 2)
    target.write_bytes(content.encode().ljust(262144))
    link = tmp_path / "build" / "Dockerfile"
    link.parent.mkdir()
    link.symlink_to(target)

    spec = TemplateSpec().from_dockerfile(str(link))
    spec.validate()
    assert spec.to_proto().dockerfile.content.encode() == target.read_bytes()
    assert spec.local_context_to_upload() == LocalContext(dir=str(link.parent), paths=(".",))


def test_from_dockerfile_directory_is_inline(tmp_path):
    assert TemplateSpec().from_dockerfile(str(tmp_path)).to_proto().dockerfile.content == str(tmp_path)


@pytest.mark.parametrize("mode", [stat.S_IFIFO, stat.S_IFCHR])
def test_from_dockerfile_rejects_special_paths_before_open(mode):
    special = os.stat_result((mode,) + (0,) * 9)
    with patch("os.stat", return_value=special), patch("os.open") as opener:
        with pytest.raises(TemplateSpecValidationError, match="not a regular file"):
            TemplateSpec().from_dockerfile("Dockerfile")
        opener.assert_not_called()


def test_from_dockerfile_rechecks_descriptor(tmp_path):
    path = tmp_path / "Dockerfile"
    path.write_text("FROM alpine")
    with (
        patch("os.fstat", return_value=tmp_path.stat()),
        pytest.raises(TemplateSpecValidationError, match="not a regular file"),
    ):
        TemplateSpec().from_dockerfile(str(path))


def test_from_dockerfile_bounds_read_even_when_size_is_zero(tmp_path):
    path = tmp_path / "Dockerfile"
    path.touch()
    empty = path.stat()
    path.write_bytes(b"\r\n" * 131073)
    with (
        patch("os.stat", return_value=empty),
        patch("os.fstat", return_value=empty),
        pytest.raises(TemplateSpecValidationError, match="larger than 262144 bytes"),
    ):
        TemplateSpec().from_dockerfile(str(path))


def test_from_dockerfile_text():
    spec = TemplateSpec().from_dockerfile("FROM golang:1.23")
    assert spec.to_proto().dockerfile.content == "FROM golang:1.23"
    assert spec.local_context_to_upload() is None

    with_copy = TemplateSpec().from_dockerfile("FROM node:22\nCOPY . /app\n", context="./web")
    assert with_copy.local_context_to_upload() == LocalContext(dir="./web", paths=(".",))


def test_from_dockerfile_reports_conflicts_in_server_order():
    original = TemplateSpec().run("true").workdir("/app")
    mixed = original.from_dockerfile("FROM alpine\n").with_git_context("https://example.com/repo")
    with pytest.raises(TemplateSpecValidationError) as exc:
        mixed.validate()
    assert exc.value.violations == (
        "steps: steps cannot be combined with a Dockerfile: its RUN, COPY and ADD instructions are the steps",
        "workdir: workdir cannot be combined with a Dockerfile: use WORKDIR",
        "context.source.git: a Dockerfile reads an uploaded build context, not a Git context",
    )
    original.validate()


def test_from_dockerfile_rejects_a_later_copy():
    spec = TemplateSpec().from_dockerfile("FROM alpine\n").copy("src", "/app")
    with pytest.raises(TemplateSpecValidationError, match="steps cannot be combined"):
        spec.validate()


def test_from_dockerfile_keeps_configuration_and_accepts_stored_specs():
    config = TemplateSpec().user("app").build_env({"MODE": "prod"}).start("serve", workdir="/app")
    spec = config.from_dockerfile("FROM alpine\nCOPY . /app\nCMD echo default\n").with_uploaded_context("a" * 64)
    spec.validate()
    before, after = config.to_proto(), spec.to_proto()
    assert after.user == before.user
    assert after.build == before.build
    assert after.runtime == before.runtime

    stored = spec.from_container_image("docker.io/library/alpine:latest").start_from_image()
    again = TemplateSpec.from_json(stored.to_json())
    again.validate()
    assert again == stored


def test_dockerfile_context_directory_does_not_request_an_upload():
    spec = TemplateSpec().from_dockerfile("FROM alpine\n# COPY . /app\nRUN echo ADD file /dest\n", context="src")
    assert spec.local_context_to_upload() is None
    assert spec.with_local_context(LocalContext(dir="src")).local_context_to_upload() is None
    selected = LocalContext(dir="src", paths=("dist",))
    assert spec.with_local_context(selected).local_context_to_upload() == selected


def test_dockerfile_add_defaults_to_directory_unless_paths_are_selected():
    spec = TemplateSpec().from_dockerfile("FROM alpine\n  aDd dist /app\n").with_local_context(
        LocalContext(dir="src", ignore=("*.log",))
    )
    assert spec.local_context_to_upload() == LocalContext(dir="src", paths=(".",), ignore=("*.log",))
    selected = LocalContext(dir="src", paths=("dist",))
    assert spec.with_local_context(selected).local_context_to_upload() == selected


@pytest.mark.parametrize(
    "content, reads_context",
    [
        ("FROM alpine\nRUN cat > /etc/motd <<EOF\nCOPY private /app\nEOF\n", False),
        ("FROM alpine\nRUN --mount=type=cache <<EOF\nADD . /app\nEOF\n", False),
        ("FROM alpine\nRUN cat 3<<-\"EOF\"\nCOPY private /app\n\tEOF\n", False),
        ("FROM alpine\nRUN cat <<'EOF' | sh\nADD x /app\nEOF\n", False),
        ("FROM alpine\nRUN echo \"literal <<EOF\"\nCOPY src /app\n", True),
        ("FROM alpine\nRUN echo $((1<<2))\nADD x /app\n", True),
        ("FROM alpine\nRUN echo \\<<END\nCOPY x /app\n", True),
        ("FROM alpine\nRUN <<EOF\nCOPY x /y\nEOF\n", False),
        ("FROM alpine\nRUN echo \\\nADD x /y\n", False),
        ("FROM alpine\nRUN echo \\  \r\n # ignore\r\n\r\n  COPY x /y\n", False),
        ("FROM alpine\nRUN <<-'OUT'\ncat <<INNER\nADD x /y\nINNER\n\tCOPY x /y\n\tOUT\n", False),
        ("FROM alpine\nRUN \\\n  <<\"X\"\r\nADD x /y\r\nX\n", False),
        ("# syntax=docker/dockerfile:1\n# EsCaPe = `\nFROM alpine\nRUN echo `\nADD x /y\n", False),
        ("# note\n# escape=`\nFROM alpine\nRUN echo \\\nCOPY x /y\n", False),
        ("FROM alpine\nRUN -- <<EOF\nCOPY x /y\nEOF\n", False),
        ("FROM alpine\nRUN --'' <<'E\u2000F'\nCOPY x /y\nE\u2000F\n", False),
        ("FROM alpine\n\u0085RUN \u2000<<EOF\nADD x /y\nEOF\n", False),
        ("FROM alpine\nRUN echo \\\n  \\\n COPY x /y\nADD real /tmp/real\n", True),
        ("FROM alpine\nRUN <<OUT\n  OUT\nCOPY x /y\nOUT\n", False),
        ("FROM alpine\nRUN <<OUT\nRUN <<INNER\nINNER\nCOPY x /y\nOUT\n", False),
        ("FROM alpine\nCOPY src /dst \\\n", True),
        ("FROM alpine\nRUN echo \\\nADD x /y \\\n", False),
        ("# escape=`\nFROM alpine\nADD`\n src /dest\n", True),
        ("FROM alpine\nENV FOO=abc\\\nCOPY file /dest\n", False),
        ("FROM alpine\n # ADD x /y\nRUN echo COPY x /y\n", False),
        ("FROM alpine\nRUN <<-EOF\n# comment\n\tEOF\n  cOpY\t--chmod=755 x /y\n", True),
        ("FROM alpine\nRUN echo '<<EOF'\nADD x /y\n", True),
        ("FROM alpine\nCO\\\nPY [\"x\", \"/y\"]\n", True),
        ("FROM alpine\nCOPY \\\n # comment\n x /y\n", True),
        ("FROM alpine\nRUN echo \\\\\nADD x /y\n", True),
        ("\ufeff# escape=`\nFROM alpine\nRUN echo \\\nCOPY x /y\n", True),
    ],
)
def test_dockerfile_context_instructions(content, reads_context):
    spec = TemplateSpec().from_dockerfile(content)
    assert spec.local_context_to_upload() == (LocalContext(paths=(".",)) if reads_context else None)
    local = spec.with_local_context(LocalContext(dir="src"))
    assert local.local_context_to_upload() == (LocalContext(dir="src", paths=(".",)) if reads_context else None)


def test_from_dockerfile_accepts_128_character_build_arg_key():
    TemplateSpec().from_dockerfile("FROM alpine\n", build_args={"_" + "1" * 127: "x"}).validate()


@pytest.mark.parametrize("key", ["A" * 129, "bad-key", "ARG\n"])
def test_from_dockerfile_rejects_invalid_build_arg_key(key):
    with pytest.raises(TemplateSpecValidationError) as exc:
        TemplateSpec().from_dockerfile("FROM alpine\n", build_args={key: "x"}).validate()
    expected = (
        f"dockerfile.buildArgs: build arg {json.dumps(key)} must match"
        " [A-Za-z_][A-Za-z0-9_]* and be at most 128 characters"
    )
    assert exc.value.violations == (expected,)
    assert exc.value.args == (f"invalid template spec: {expected}",)
    assert str(exc.value) == f"invalid template spec: {expected}"


@pytest.mark.parametrize(
    "content, args, expected",
    [
        ("\n", {}, "dockerfile.content: Dockerfile content cannot be empty"),
        ("X" * 262144 + "\n", {}, "dockerfile.content: Dockerfile content supports at most 262144 bytes"),
        (
            "FROM alpine\n",
            {f"A{i}": "v" for i in range(65)},
            "dockerfile.buildArgs: Dockerfile build args support at most 64 entries",
        ),
        (
            "FROM alpine\n",
            {"ARG": "v" * 8193},
            'dockerfile.buildArgs: build arg "ARG" supports at most 8192 bytes',
        ),
    ],
    ids=["empty", "content-limit", "argument-count", "argument-size"],
)
def test_from_dockerfile_violation_messages(content, args, expected):
    with pytest.raises(TemplateSpecValidationError) as exc:
        TemplateSpec().from_dockerfile(content, build_args=args).validate()
    assert exc.value.violations == (expected,)
    assert exc.value.args == (f"invalid template spec: {expected}",)
    assert str(exc.value) == f"invalid template spec: {expected}"


@pytest.mark.parametrize(
    "content",
    [
        "FROM alpine\nRUN true\n",
        "FROM alpine\r\nRUN true\r\n",
        "FROM alpine\rRUN true\r",
        "FROM alpine\r\nRUN true\r# café\n",
    ],
    ids=["lf", "crlf", "cr", "mixed"],
)
def test_from_dockerfile_json_round_trip(tmp_path, content):
    path = tmp_path / "Dockerfile"
    path.write_bytes(content.encode())
    spec = TemplateSpec().from_dockerfile(str(path), build_args={"A": "1"})
    inline = TemplateSpec().from_dockerfile(content, build_args={"A": "1"})
    assert spec.to_proto().dockerfile == inline.to_proto().dockerfile
    again = TemplateSpec.from_json(spec.to_json())
    assert again.to_proto().dockerfile.content == content
    assert dict(again.to_proto().dockerfile.build_args) == {"A": "1"}


@pytest.mark.parametrize("resource", [False, True])
def test_from_dockerfile_names_the_registry_credential(resource):
    credential_id = "0195f137-9a14-7a0b-b829-4e6ff55e2fc5"
    credential = SimpleNamespace(id=credential_id) if resource else credential_id
    spec = TemplateSpec().from_dockerfile("FROM ghcr.io/acme/base:1\n", credential=credential)
    proto = spec.to_proto()
    assert proto.dockerfile.credential_id == credential_id
    assert not proto.HasField("base")
    again = TemplateSpec.from_json(spec.to_json())
    assert again.to_proto().dockerfile.credential_id == credential_id
