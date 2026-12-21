
import json
import re

import pytest
from _parity import PARITY_VECTORS
from hypothesis import given
from hypothesis import strategies as st

from tenki_sandbox import Image, TemplateSpec, TemplateSpecValidationError
from tenki_sandbox.models import Snapshot, Template
from tenki_sandbox.template_spec import well_formed_base
from tenki_sandbox import BASE_IMAGE_V1, BASE_IMAGE_V2, SPEC_VERSION_LUXOR, SPEC_VERSION_SANDBOX


def test_template_spec():
    spec = TemplateSpec()

    assert (spec.to_dict(), _violations(spec)) == ({}, ())


def test_spec_matches_canonical_filesystem_example():
    spec = (
        TemplateSpec()
        .from_base_image(BASE_IMAGE_V1)
        .workdir("/home/tenki/app")
        .with_git_context(
            "https://github.com/acme/app",
            "main",
            dest="/home/tenki/app",
            mode="contents",
            ignore=[".git/cache"],
        )
        .build_env({"NODE_ENV": "production"})
        .run("npm ci", timeout=1800)
        .copy("ops/nginx.conf", "/etc/nginx/nginx.conf")
        .write_file("/home/tenki/app/.template-built", "ready\n")
        .runtime_env({"PORT": "3000"})
        .start(
            "npm run dev",
            run_at="build",
            workdir="/home/tenki/app",
            restart_policy="on_failure",
            snapshot_mode="filesystem",
            ready_when={
                "timeout": 60,
                "poll_interval": 1,
                "checks": [
                    {
                        "http": {
                            "url": "http://127.0.0.1:3000/health",
                            "success_status_codes": [200, 204],
                        }
                    }
                ],
            },
            stop_grace_seconds=30,
        )
        .resources(cpu_cores=2, memory_mb=4096, disk_size_gb=10)
    )
    spec.validate()
    assert spec.to_dict() == {
        "base": {"baseImageVersion": "v1"},
        "workdir": "/home/tenki/app",
        "context": {
            "source": {
                "git": {"repo": "https://github.com/acme/app", "ref": "main"}
            },
            "checkout": {"dest": "/home/tenki/app", "mode": "contents"},
            "ignore": [".git/cache"],
        },
        "build": {"env": {"NODE_ENV": "production"}},
        "steps": [
            {"run": {"command": "npm ci", "timeoutSeconds": 1800}},
            {"copy": {"src": "ops/nginx.conf", "dest": "/etc/nginx/nginx.conf"}},
            {
                "writeFile": {
                    "path": "/home/tenki/app/.template-built",
                    "content": "cmVhZHkK",
                }
            },
        ],
        "runtime": {
            "env": {"PORT": "3000"},
            "runAt": "build",
            "start": {"command": "npm run dev", "workdir": "/home/tenki/app"},
            "restartPolicy": "on-failure",
            "snapshotMode": "filesystem",
            "readyWhen": {
                "timeoutSeconds": 60,
                "pollIntervalSeconds": 1,
                "checks": [
                    {
                        "http": {
                            "url": "http://127.0.0.1:3000/health",
                            "successStatusCodes": [200, 204],
                        }
                    }
                ],
            },
            "stopGraceSeconds": 30,
        },
        "resources": {"cpuCores": 2, "memoryMb": 4096, "diskSizeGb": 10},
    }


def test_json_round_trip_and_equality():
    spec = (
        TemplateSpec()
        .with_git_context("https://github.com/acme/app", "v1.2.3")
        .apt("git", "curl")
        .pip(["uv", "ruff"])
        .start(["npm", "start"], ready_when=[3000, {"exec": "test -f /ready"}])
    )
    restored = TemplateSpec.from_json(spec.to_json())
    assert restored == spec
    assert TemplateSpec.from_dict(spec.to_dict()) == spec


def test_json_accepts_short_and_protobuf_enum_values():
    short = TemplateSpec.from_dict(
        {
            "specVersion": "tenki.template.v1",
            "base": {"image": "sandbox"},
            "context": {
                "source": {
                    "git": {"repo": "https://github.com/acme/app", "ref": "main"}
                },
                "checkout": {"mode": "directory", "name": "app"},
            },
            "build": {"env": {"KEEP": "TEMPLATE_SNAPSHOT_MODE_MEMORY"}},
            "runtime": {
                "runAt": "manual",
                "restartPolicy": "always",
                "start": {"command": "npm start"},
            },
        }
    )
    assert short.to_dict()["context"]["checkout"]["mode"] == "directory"
    assert short.to_dict()["runtime"] == {
        "runAt": "manual",
        "start": {"command": "npm start"},
        "restartPolicy": "always",
    }
    assert short.to_dict()["build"]["env"]["KEEP"] == "TEMPLATE_SNAPSHOT_MODE_MEMORY"

    legacy = TemplateSpec.from_dict(
        {
            "specVersion": "tenki.template.v1",
            "base": {"image": "sandbox"},
            "context": {
                "source": {
                    "git": {"repo": "https://github.com/acme/app", "ref": "main"}
                },
                "checkout": {"mode": "TEMPLATE_CHECKOUT_MODE_CONTENTS"},
            },
            "runtime": {
                "runAt": "TEMPLATE_RUNTIME_RUN_AT_BUILD",
                "restartPolicy": "TEMPLATE_RESTART_POLICY_ON_FAILURE",
                "snapshotMode": "TEMPLATE_SNAPSHOT_MODE_MEMORY",
                "start": {"command": "npm start"},
                "readyWhen": {"timeoutSeconds": 60, "checks": [{"port": 3000}]},
            },
        }
    )
    assert legacy.to_dict()["context"]["checkout"]["mode"] == "contents"
    assert legacy.to_dict()["runtime"]["runAt"] == "build"
    assert legacy.to_dict()["runtime"]["restartPolicy"] == "on-failure"
    assert legacy.to_dict()["runtime"]["snapshotMode"] == "memory"


def test_json_rejects_unknown_short_enum_value():
    with pytest.raises(TemplateSpecValidationError):
        TemplateSpec.from_dict(
            {
                "specVersion": "tenki.template.v1",
                "base": {"image": "sandbox"},
                "runtime": {
                    "runAt": "startup",
                    "start": {"command": "npm start"},
                },
            }
        )


@pytest.mark.parametrize("case", PARITY_VECTORS["template_spec_versions"], ids=lambda case: case["name"])
def test_validate_spec_version_and_base(case):
    spec = TemplateSpec.from_json(case["spec"])

    assert (spec.to_dict(), _violations(spec) == ()) == (json.loads(case["spec"]), case["valid"])


_BASE_VIOLATION = "base: Not a valid sandbox base version"


def _violations(spec):
    try:
        spec.validate()
    except TemplateSpecValidationError as err:
        return err.violations
    return ()


@pytest.mark.parametrize(
    ("name", "build", "want"),
    [
        (
            "When_base_is_well_formed_then_should_set_only_the_trimmed_base_version",
            lambda: TemplateSpec().workdir("/srv/app").from_base_image(" v2 "),
            ({"base": {"baseImageVersion": BASE_IMAGE_V2}, "workdir": "/srv/app"}, False),
        ),
        (
            "When_another_base_is_set_then_should_replace_it_and_keep_the_spec_version",
            lambda: TemplateSpec().spec_version(SPEC_VERSION_SANDBOX).from_image("acme/app:latest").from_base_image(BASE_IMAGE_V2),
            ({"specVersion": SPEC_VERSION_SANDBOX, "base": {"baseImageVersion": BASE_IMAGE_V2}}, False),
        ),
        (
            "When_base_is_unknown_but_well_formed_then_should_leave_it_to_the_server",
            lambda: TemplateSpec().from_base_image("v3"),
            ({"base": {"baseImageVersion": "v3"}}, False),
        ),
        (
            "When_base_is_malformed_then_should_keep_the_spec_and_mark_the_base_invalid",
            lambda: TemplateSpec().from_base_image(BASE_IMAGE_V2).from_base_image("V2"),
            ({"base": {"baseImageVersion": BASE_IMAGE_V2}}, True),
        ),
        (
            "When_base_is_blank_then_should_mark_the_base_invalid",
            lambda: TemplateSpec().from_base_image(" "),
            ({}, True),
        ),
        (
            "When_base_is_not_a_string_then_should_mark_the_base_invalid",
            lambda: TemplateSpec().from_base_image(None),
            ({}, True),
        ),
        (
            "When_a_malformed_base_is_followed_by_a_blank_base_then_should_stay_invalid",
            lambda: TemplateSpec().from_base_image("V2").from_base_image(""),
            ({}, True),
        ),
        (
            "When_a_malformed_base_is_followed_by_other_settings_then_should_stay_invalid",
            lambda: TemplateSpec().from_base_image("V2").workdir("/srv/app"),
            ({"workdir": "/srv/app"}, True),
        ),
    ],
)
def test_from_base_image(name, build, want):
    spec = build()

    assert (spec.to_dict(), _BASE_VIOLATION in _violations(spec)) == want


_PARENT_ID = "8d995c1c-8e24-4b3a-a8ab-a00316357385"


@pytest.mark.parametrize(
    ("name", "build", "want"),
    [
        (
            "When_a_v2_parent_template_sets_the_sandbox_spec_then_should_keep_the_parent",
            lambda: TemplateSpec().from_template(_PARENT_ID).spec_version(" sandbox.template.v1 "),
            {"specVersion": SPEC_VERSION_SANDBOX, "base": {"templateId": _PARENT_ID}},
        ),
        (
            "When_a_version_is_set_on_a_base_then_should_keep_the_base",
            lambda: TemplateSpec().from_base_image(BASE_IMAGE_V2).spec_version(SPEC_VERSION_SANDBOX),
            {"specVersion": SPEC_VERSION_SANDBOX, "base": {"baseImageVersion": BASE_IMAGE_V2}},
        ),
    ],
)
def test_spec_version(name, build, want):
    assert build().to_dict() == want


def test_builder_leaves_spec_version_base_and_workdir_to_server():
    spec = (
        TemplateSpec()
        .with_git_context("https://github.com/acme/node-api", "main")
        .run("npm ci")
        .start("npm start")
    )
    proto = spec.to_proto()
    assert proto.spec_version == ""
    assert not proto.HasField("base")
    assert proto.workdir == ""
    assert proto.context.checkout.dest == ""
    assert proto.steps[0].run.workdir == ""
    assert proto.runtime.start.workdir == ""
    spec.validate()


def test_memory_snapshot_mode_requires_build_runtime_and_ready_when():
    # memory without run_at=build: run_at defaults to boot -> rejected
    boot = TemplateSpec().start("npm run dev", snapshot_mode="memory")
    with pytest.raises(TemplateSpecValidationError) as err:
        boot.validate()
    assert any("only valid for build runtime" in v for v in err.value.violations)

    # build runtime without ready_when -> rejected
    no_ready = TemplateSpec().start("npm run dev", run_at="build")
    with pytest.raises(TemplateSpecValidationError) as err:
        no_ready.validate()
    assert any("requires ready_when" in v for v in err.value.violations)

    # complete memory workflow spec is accepted
    memory = TemplateSpec().start(
        ["npm", "run", "dev"],
        run_at="build",
        snapshot_mode="memory",
        ready_when=[
            3000,
            {"http": "http://127.0.0.1:3000/health"},
            {"exec": {"command": "test -f /home/tenki/app/.ready", "timeout": 5}},
        ],
    )
    memory.validate()
    runtime = memory.to_dict()["runtime"]
    assert runtime["snapshotMode"] == "memory"
    assert runtime["readyWhen"]["timeoutSeconds"] == 60


def test_ready_when_mapping_kwargs_override_without_mutation():
    ready = {"timeout": 60, "poll_interval": 1, "checks": [3000]}
    original = dict(ready)

    runtime = TemplateSpec().ready_when(ready, timeout=120, poll_interval=5).to_dict()[
        "runtime"
    ]

    assert ready == original
    assert runtime["readyWhen"] == {
        "timeoutSeconds": 120,
        "pollIntervalSeconds": 5,
        "checks": [{"port": 3000}],
    }


def test_process_compose_runtime():
    spec = TemplateSpec().process_compose(
        "process-compose.yaml",
        workdir="/home/tenki/app",
        env_files=[".env.template"],
        run_at="boot",
        restart_policy="never",
    )
    spec.validate()
    runtime = spec.to_dict()["runtime"]
    assert runtime["processCompose"] == {
        "configPath": "process-compose.yaml",
        "workdir": "/home/tenki/app",
        "envFiles": [".env.template"],
    }
    assert runtime["runAt"] == "boot"
    assert runtime["restartPolicy"] == "never"
    escape = TemplateSpec().process_compose("../evil.yaml")
    with pytest.raises(TemplateSpecValidationError):
        escape.validate()


def test_env_merging_is_immutable_and_additive():
    base = TemplateSpec().build_env({"A": "1"})
    merged = base.build_env({"B": "2"})
    assert base.to_dict()["build"]["env"] == {"A": "1"}
    assert merged.to_dict()["build"]["env"] == {"A": "1", "B": "2"}


def test_directory_checkout_name_rules():
    spec = TemplateSpec().with_git_context(
        "https://github.com/acme/app", "main", mode="directory", name="app"
    )
    spec.validate()
    bad = TemplateSpec().with_git_context(
        "https://github.com/acme/app", "main", mode="contents", name="app"
    )
    with pytest.raises(TemplateSpecValidationError) as err:
        bad.validate()
    assert any("directory" in v for v in err.value.violations)


def test_file_operation_steps():
    spec = (
        TemplateSpec()
        .mkdir("/opt/app", parents=True, mode=0o755)
        .remove("/tmp/scratch", recursive=True)
        .rename("/opt/app/a", "/opt/app/b")
        .symlink("/opt/app/b", "/usr/local/bin/app", name="link it")
    )
    spec.validate()
    steps = spec.to_dict()["steps"]
    assert steps[0]["mkdir"] == {"path": "/opt/app", "parents": True, "mode": 0o755}
    assert steps[1]["remove"] == {"path": "/tmp/scratch", "recursive": True}
    assert steps[2]["rename"] == {"src": "/opt/app/a", "dest": "/opt/app/b"}
    assert steps[3] == {
        "name": "link it",
        "symlink": {"target": "/opt/app/b", "path": "/usr/local/bin/app"},
    }


@pytest.mark.parametrize("case", PARITY_VECTORS["step_names"])
def test_unicode_step_name_length(case):
    spec = TemplateSpec().run("true", name="🌍" * case["count"])
    if case["valid"]:
        spec.validate()
    else:
        with pytest.raises(ValueError, match="name"):
            spec.validate()


@pytest.mark.parametrize("case", PARITY_VECTORS["commands"])
def test_unicode_command_length(case):
    command = "🌍" * case["count"]
    if case["valid"]:
        TemplateSpec().run(command).validate()
    else:
        with pytest.raises(ValueError):
            TemplateSpec().run(command).validate()


@given(st.text())
def test_authored_command_round_trip(text):
    base = TemplateSpec()
    before = base.to_json()
    spec = base.run("echo " + text)
    spec.validate()
    assert TemplateSpec.from_json(spec.to_json()) == spec
    assert base.to_json() == before
    with pytest.raises(ValueError, match="command cannot be empty"):
        base.run("")


def test_from_container_image_serializes_without_changing_from_image():
    spec = (
        TemplateSpec()
        .from_container_image(
            " ubuntu:24.04 ", platform="linux/amd64", user="app", env={"APP_MODE": "template"}
        )
        .run("apt-get update")
    )
    # Same document as the TypeScript and Go container image serialization tests.
    assert json.loads(spec.to_json()) == json.loads(
        '{"base":{"containerImage":{"ref":"ubuntu:24.04",'
        '"platform":"linux/amd64","user":"app","env":{"APP_MODE":"template"}}},'
        '"steps":[{"run":{"command":"apt-get update"}}]}'
    )
    spec.validate()
    assert TemplateSpec.from_json(spec.to_json()).to_dict() == spec.to_dict()

    assert TemplateSpec().from_container_image("ubuntu:24.04").to_dict()["base"] == {
        "containerImage": {"ref": "ubuntu:24.04"}
    }
    assert TemplateSpec().from_image("ubuntu:24.04").to_dict()["base"] == {"image": "ubuntu:24.04"}
    with pytest.raises(TemplateSpecValidationError) as err:
        TemplateSpec().from_container_image(" ").validate()
    assert "base.containerImage.ref: container image reference cannot be empty" in err.value.violations
    for env in ({"1BAD": "v"}, {"A": "v" * 8193}, {"A": "a\0b"}):
        with pytest.raises(TemplateSpecValidationError) as err:
            TemplateSpec().from_container_image("ubuntu:24.04", env=env).validate()
        assert [v.split(":")[0] for v in err.value.violations] == ["base.containerImage.env"]


def test_start_from_image_runs_the_image_entrypoint_and_cmd():
    base = TemplateSpec.from_dict(
        {"specVersion": "tenki.template.v1", "base": {"containerImage": {"ref": "nginx:1.27"}}}
    )
    spec = base.start_from_image(run_at="build", snapshot_mode="memory", ready_when=[80])
    assert spec.to_dict()["runtime"]["start"] == {"fromImage": True}
    spec.validate()

    with pytest.raises(TemplateSpecValidationError) as err:
        TemplateSpec().start_from_image().validate()
    assert "runtime.start.fromImage: requires a container image base" in err.value.violations

    mixed = TemplateSpec.from_dict(
        {
            "specVersion": "tenki.template.v1",
            "base": {"containerImage": {"ref": "nginx:1.27"}},
            "runtime": {"start": {"fromImage": True, "command": "nginx"}},
        }
    )
    with pytest.raises(TemplateSpecValidationError) as err:
        mixed.validate()
    assert "runtime.start: from_image cannot be combined with command or argv" in err.value.violations


@pytest.mark.parametrize(
    ("name", "build", "want"),
    [
        ("When_the_spec_sets_no_version_or_base_then_should_leave_them_to_the_server", lambda: TemplateSpec(), ()),
        ("When_base_is_well_formed_then_should_leave_it_to_the_server", lambda: TemplateSpec().from_base_image("v3"), ()),
        ("When_base_is_malformed_then_should_report_a_base_violation", lambda: TemplateSpec().from_base_image("V2"), (_BASE_VIOLATION,)),
        (
            "When_a_loaded_base_version_is_malformed_then_should_report_it",
            lambda: TemplateSpec.from_dict({"base": {"baseImageVersion": "V2"}}),
            ("base.baseImageVersion: Not a valid sandbox base version",),
        ),
        (
            "When_the_base_has_no_source_then_should_require_one",
            lambda: TemplateSpec.from_dict({"base": {}}),
            ("base: exactly one base source is required",),
        ),
        (
            "When_copy_timeout_and_package_rules_break_then_should_collect_every_violation",
            lambda: TemplateSpec().copy("../escape", "relative/dest").run("npm ci", timeout=99999999).apt("-bad-flag"),
            (
                "steps[0].copy.src: must be context-relative and cannot traverse above context",
                "steps[0].copy.dest: must be an absolute path",
                "steps[1].run.timeoutSeconds: must be at most 86400",
                "steps[2].apt.packages[0]: invalid package name '-bad-flag'",
            ),
        ),
        (
            "When_a_run_step_sets_both_command_and_argv_then_should_reject_it",
            lambda: TemplateSpec.from_dict(
                {
                    "specVersion": "tenki.template.v1",
                    "base": {"image": "sandbox"},
                    "steps": [{"run": {"command": "npm ci", "argv": ["npm", "ci"]}}],
                }
            ),
            ("steps[0].run: exactly one of command or argv is required",),
        ),
        (
            "When_an_http_check_targets_another_host_then_should_require_localhost",
            lambda: TemplateSpec().start("npm start", run_at="build", ready_when=[{"http": "http://example.com/health"}]),
            ("runtime.readyWhen.checks[0].http.url: must be a localhost http(s) URL",),
        ),
        (
            "When_resources_exceed_their_bounds_then_should_report_each",
            lambda: TemplateSpec().resources(cpu_cores=129, memory_mb=513, disk_size_gb=2),
            (
                "resources.cpuCores: must be between 0 and 128",
                "resources.memoryMb: must be aligned to 2 MiB",
                "resources.diskSizeGb: must be 0 or between 5 and 100",
            ),
        ),
    ],
)
def test_validate(name, build, want):
    assert _violations(build()) == want


@pytest.mark.parametrize(
    ("name", "payload", "want"),
    [
        (
            "When_the_json_has_an_unknown_field_then_should_reject_it",
            json.dumps({"specVersion": "tenki.template.v1", "base": {"image": "sandbox"}, "bogus": True}),
            (r".*no field named \"bogus\".*",),
        ),
        (
            "When_the_json_repeats_a_field_then_should_reject_it",
            '{"specVersion":"tenki.template.v1","specVersion":"tenki.template.v1"}',
            (re.escape("duplicate JSON field 'specVersion'"),),
        ),
        ("When_the_json_is_a_list_then_should_require_an_object", "[]", (re.escape("template spec JSON must be an object"),)),
        ("When_the_json_is_null_then_should_require_an_object", "null", (re.escape("template spec JSON must be an object"),)),
        ("When_the_json_is_a_number_then_should_require_an_object", "1", (re.escape("template spec JSON must be an object"),)),
        ("When_the_json_is_a_string_then_should_require_an_object", '"text"', (re.escape("template spec JSON must be an object"),)),
    ],
)
def test_from_json_errors(name, payload, want):
    with pytest.raises(TemplateSpecValidationError) as err:
        TemplateSpec.from_json(payload)

    assert len(err.value.violations) == len(want)
    assert all(re.fullmatch(pattern, violation, re.S) for pattern, violation in zip(want, err.value.violations))


@pytest.mark.parametrize(
    ("name", "payload", "want"),
    [
        (
            "When_the_json_uses_the_removed_luxor_version_then_should_leave_it_to_the_server",
            {"specVersion": SPEC_VERSION_LUXOR, "base": {"image": "sandbox"}},
            (
                {"specVersion": SPEC_VERSION_LUXOR, "base": {"image": "sandbox"}},
                (),
                {"base": {"baseImageVersion": BASE_IMAGE_V2}},
            ),
        ),
        (
            "When_the_json_spec_version_is_unknown_then_should_leave_it_to_the_server",
            {"specVersion": "tenki.template.v2", "base": {"image": "sandbox"}},
            (
                {"specVersion": "tenki.template.v2", "base": {"image": "sandbox"}},
                (),
                {"base": {"baseImageVersion": BASE_IMAGE_V2}},
            ),
        ),
        (
            "When_the_json_uses_the_v2_spec_then_should_load_it",
            {"specVersion": SPEC_VERSION_SANDBOX, "base": {"image": "sandbox-v2"}},
            (
                {"specVersion": SPEC_VERSION_SANDBOX, "base": {"image": "sandbox-v2"}},
                (),
                {"base": {"baseImageVersion": BASE_IMAGE_V2}},
            ),
        ),
    ],
)
def test_from_json(name, payload, want):
    spec = TemplateSpec.from_json(json.dumps(payload))

    migrated = spec.spec_version("").from_base_image(BASE_IMAGE_V2)
    assert (spec.to_dict(), _violations(spec), migrated.to_dict()) == want


@pytest.mark.parametrize(
    ("name", "build", "want"),
    [
        (
            "When_an_image_is_set_then_should_use_it",
            lambda: TemplateSpec().from_image("acme/app:latest"),
            ({"base": {"image": "acme/app:latest"}}, False),
        ),
        (
            "When_an_image_object_is_set_then_should_use_its_digest_ref",
            lambda: TemplateSpec().from_image(Image(ref="acme/node-api", digest_ref="acme/node-api@sha256:" + "a" * 64)),
            ({"base": {"image": "acme/node-api@sha256:" + "a" * 64}}, False),
        ),
        (
            "When_a_malformed_base_is_replaced_by_an_image_then_should_clear_the_mark",
            lambda: TemplateSpec().from_base_image("V2").from_image("acme/app:latest"),
            ({"base": {"image": "acme/app:latest"}}, False),
        ),
    ],
)
def test_from_image(name, build, want):
    spec = build()

    assert (spec.to_dict(), _BASE_VIOLATION in _violations(spec)) == want


_TEMPLATE = Template(id="0190a5a0-0000-7000-8000-000000000001", workspace_id="w", name="n")
_SNAPSHOT = Snapshot(id="0190a5a0-0000-7000-8000-000000000002", session_id="s", state="READY")


@pytest.mark.parametrize(
    ("name", "build", "want"),
    [
        (
            "When_a_parent_template_object_is_set_then_should_use_its_id",
            lambda: TemplateSpec().from_template(_TEMPLATE),
            ({"base": {"templateId": _TEMPLATE.id}}, False),
        ),
        (
            "When_a_parent_template_id_is_set_then_should_use_it",
            lambda: TemplateSpec().from_template(_TEMPLATE.id),
            ({"base": {"templateId": _TEMPLATE.id}}, False),
        ),
        (
            "When_a_malformed_base_is_replaced_by_a_template_then_should_clear_the_mark",
            lambda: TemplateSpec().from_base_image("V2").from_template(_TEMPLATE.id),
            ({"base": {"templateId": _TEMPLATE.id}}, False),
        ),
    ],
)
def test_from_template(name, build, want):
    spec = build()

    assert (spec.to_dict(), _BASE_VIOLATION in _violations(spec)) == want


@pytest.mark.parametrize(
    ("name", "build", "want"),
    [
        (
            "When_a_parent_snapshot_object_is_set_then_should_use_its_id",
            lambda: TemplateSpec().from_snapshot(_SNAPSHOT),
            ({"base": {"snapshotId": _SNAPSHOT.id}}, False),
        ),
        (
            "When_a_malformed_base_is_replaced_by_a_snapshot_then_should_clear_the_mark",
            lambda: TemplateSpec().from_base_image("V2").from_snapshot(_SNAPSHOT.id),
            ({"base": {"snapshotId": _SNAPSHOT.id}}, False),
        ),
    ],
)
def test_from_snapshot(name, build, want):
    spec = build()

    assert (spec.to_dict(), _BASE_VIOLATION in _violations(spec)) == want


_EVOLVE_BASE = TemplateSpec().from_image("acme/app:latest")


@pytest.mark.parametrize(
    ("name", "build", "want"),
    [
        (
            "When_a_spec_is_branched_then_should_leave_the_original_unchanged",
            lambda: (_EVOLVE_BASE.run("npm ci"), _EVOLVE_BASE)[1],
            {"base": {"image": "acme/app:latest"}},
        ),
        (
            "When_a_branch_adds_a_step_then_should_carry_only_its_own_step",
            lambda: _EVOLVE_BASE.run("pip install -r requirements.txt"),
            {
                "base": {"image": "acme/app:latest"},
                "steps": [{"run": {"command": "pip install -r requirements.txt"}}],
            },
        ),
    ],
)
def test_evolve(name, build, want):
    assert build().to_dict() == want


@given(st.from_regex(r"[a-z0-9][a-z0-9._-]{0,31}", fullmatch=True), st.from_regex(r"[ \t]{0,3}", fullmatch=True))
def test_from_base_image_properties_valid(base, padding):
    assert _violations(TemplateSpec().from_base_image(f"{padding}{base}{padding}")) == ()


@given(st.text().filter(lambda base: not well_formed_base(base.strip())))
def test_from_base_image_properties_invalid(base):
    marked = TemplateSpec().from_base_image(base)

    assert _violations(marked) == (_BASE_VIOLATION,)
    assert _violations(marked.from_image("acme/app:latest")) == ()


@given(
    st.from_regex(r"[a-z][a-z0-9.]{0,15}\.v[0-9]", fullmatch=True),
    st.from_regex(r"[a-z0-9-]{1,10}(/[a-z0-9-]{1,10})?(:[a-z0-9.]{1,5})?", fullmatch=True),
)
def test_validate_spec_version_base_properties(version, image):
    assert _violations(TemplateSpec().from_image(image).spec_version(version)) == ()


@pytest.mark.parametrize(
    ("name", "build"),
    [
        ("When_the_spec_sets_no_base_then_should_return_the_runtime", lambda: TemplateSpec().start("npm start")),
        (
            "When_the_spec_keeps_the_old_default_base_then_should_return_the_runtime",
            lambda: TemplateSpec().from_image("sandbox").start("npm start"),
        ),
        (
            "When_the_spec_has_no_base_then_should_return_the_runtime",
            lambda: TemplateSpec.from_json('{"runtime": {"start": {"command": "npm start"}}}'),
        ),
        (
            "When_the_base_has_no_source_then_should_return_the_runtime",
            lambda: TemplateSpec.from_json('{"base": {}, "runtime": {"start": {"command": "npm start"}}}'),
        ),
    ],
)
def test_to_direct_runtime_proto(name, build):
    runtime = build()._to_direct_runtime_proto()

    assert (runtime.WhichOneof("entrypoint"), runtime.start.command) == ("start", "npm start")


def test_to_direct_runtime_proto_errors():
    with pytest.raises(ValueError, match=r"runtime settings only; configure launch image, base \(from_base_image\)"):
        TemplateSpec().from_base_image(BASE_IMAGE_V2).start("npm start")._to_direct_runtime_proto()
