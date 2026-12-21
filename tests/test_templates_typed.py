
import threading

import pytest
from _fakes import (
    BUILD_ID,
    DIGEST,
    TEMPLATE_ID,
    FakeTemplatesRPC,
    _build_proto,
)
from google.protobuf.any_pb2 import Any

from tenki_sandbox import (
    AsyncClient,
    Client,
    Image,
    SandboxWarning,
    SandboxWarningCode,
    SandboxWarningNotification,
    TemplateSpec,
)
from tenki_sandbox._internal.proto.buf.validate import validate_pb2
from tenki_sandbox._pb import template_pb
from tenki_sandbox.aio.resources import AsyncTemplates
from tenki_sandbox.client import build_create_session_request
from tenki_sandbox.errors import (
    ContainerImageTooLargeError,
    InvalidArgumentError,
    TemplateBuildFailedError,
    TemplateBuildWaitCancelledError,
    TemplateSpecValidationError,
    _grpc_status_message_class,
)
from tenki_sandbox.models import Template, TemplateBuild
from tenki_sandbox.resources import Templates


class AsyncFakeTemplatesRPC(FakeTemplatesRPC):
    def __init__(self, build_states=None, create_error=None, warnings=()):
        super().__init__(build_states, create_error, warnings)
        for name in (
            "create_template",
            "update_template",
            "get_template",
            "delete_template",
            "build_template",
            "get_template_build",
            "list_active_template_builds",
            "cancel_template_build",
        ):
            sync_method = getattr(FakeTemplatesRPC, name)

            async def call(req, _m=sync_method):
                return _m(self, req)

            setattr(self, name, call)


def _spec():
    return (
        TemplateSpec()
        .from_base_image("v2")
        .with_git_context("https://github.com/acme/node-api", "main")
        .run("npm ci", name="Install dependencies")
        .runtime_env({"NODE_ENV": "production"})
        .start(["npm", "start"], ready_when=[{"http": "http://localhost:3000/health"}])
    )


def test_create_with_spec_sets_builder_spec_and_exposes_typed_fields():
    rpc = FakeTemplatesRPC()
    templates = Templates(rpc)
    created = templates.create(
        workspace_id="0190a5a0-0000-7000-8000-000000000001",
        name="node-api",
        spec=_spec(),
    )
    _, req = rpc.requests[0]
    assert req.HasField("builder_spec")
    assert req.builder_spec.base.base_image_version == "v2"
    assert req.base_image_id == "" and req.setup_script == ""
    assert created.spec == _spec()
    assert created.spec_hash == DIGEST
    assert created.definition_mode == "TYPED"


def test_create_rejects_spec_with_legacy_fields():
    templates = Templates(FakeTemplatesRPC())
    with pytest.raises(ValueError, match="legacy template fields"):
        templates.create(
            workspace_id="0190a5a0-0000-7000-8000-000000000001",
            name="node-api",
            spec=_spec(),
            setup_script="apt install -y jq",
        )


def test_create_validates_spec_locally():
    templates = Templates(FakeTemplatesRPC())
    from tenki_sandbox.errors import TemplateSpecValidationError

    with pytest.raises(TemplateSpecValidationError):
        templates.create(
            workspace_id="0190a5a0-0000-7000-8000-000000000001",
            name="node-api",
            spec=TemplateSpec().copy("../a", "/b"),  # src traverses above the context
        )


def _server_validation_error():
    violations = validate_pb2.Violations(
        violations=[
            validate_pb2.Violation(
                field=validate_pb2.FieldPath(
                    elements=[
                        validate_pb2.FieldPathElement(field_name="builder_spec"),
                        validate_pb2.FieldPathElement(field_name="steps", index=0),
                        validate_pb2.FieldPathElement(field_name="run"),
                    ]
                ),
                rule_id="template_run_step.command_or_argv",
                message="exactly one of command or argv is required",
            ),
            validate_pb2.Violation(
                field=validate_pb2.FieldPath(
                    elements=[validate_pb2.FieldPathElement(field_name="workdir")]
                ),
                rule_id="string.pattern",
                message="workdir must be absolute",
            ),
            validate_pb2.Violation(
                field=validate_pb2.FieldPath(
                    elements=[
                        validate_pb2.FieldPathElement(field_name="resources", field_number=8),
                        validate_pb2.FieldPathElement(field_name="cpu_cores"),
                    ]
                ),
                message="out of range",
            ),
        ]
    )
    return _validation_error(violations)


def _validation_error(*details):
    packed_details = []
    for detail in details:
        packed = Any()
        packed.Pack(detail)
        packed_details.append(packed)
    status = _grpc_status_message_class()(
        code=3,
        message="validation failed",
        details=packed_details,
    )

    class FakeValidationError(Exception):
        def code(self):
            return type("Code", (), {"name": "INVALID_ARGUMENT"})()

        def details(self):
            return "validation failed"

        def trailing_metadata(self):
            return (("grpc-status-details-bin", status.SerializeToString()),)

    return FakeValidationError("validation failed")


@pytest.mark.parametrize(
    "roots",
    [
        ["name"], ["workspace_id"], ["tags"], ["parent_template_id"], ["build_env"],
        ["base_image_id"], ["resources"], ["builder_spec", "tags"], [""],
    ],
)
def test_create_keeps_non_spec_violations_as_invalid_arguments(roots):
    details = []
    for root in roots:
        violation = validate_pb2.Violation(message="invalid")
        if root:
            element = violation.field.elements.add(field_name=root)
            if root == "resources":
                element.field_number = 7
        details.append(validate_pb2.Violations(violations=[violation]))
    raw = _validation_error(*details)
    templates = Templates(FakeTemplatesRPC(create_error=raw))
    with pytest.raises(InvalidArgumentError, match="^validation failed$") as err:
        templates.create(name="node-api", spec=_spec())
    assert type(err.value) is InvalidArgumentError
    assert err.value.__cause__ is raw


def test_create_maps_all_server_spec_violations():
    templates = Templates(FakeTemplatesRPC(create_error=_server_validation_error()))
    with pytest.raises(TemplateSpecValidationError) as err:
        templates.create(
            workspace_id="0190a5a0-0000-7000-8000-000000000001",
            name="node-api",
            spec=_spec(),
        )
    assert err.value.violations == (
        "builderSpec.steps[0].run: exactly one of command or argv is required",
        "workdir: workdir must be absolute",
        "resources.cpuCores: out of range",
    )
    assert isinstance(err.value, InvalidArgumentError)


def test_create_maps_server_spec_violations_the_transport_already_mapped():
    raw = _server_validation_error()
    try:
        raise InvalidArgumentError("validation failed") from raw
    except InvalidArgumentError as mapped:
        transport_error = mapped
    templates = Templates(FakeTemplatesRPC(create_error=transport_error))
    with pytest.raises(TemplateSpecValidationError) as err:
        templates.create(
            workspace_id="0190a5a0-0000-7000-8000-000000000001",
            name="node-api",
            spec=_spec(),
        )
    assert err.value.violations[0] == "builderSpec.steps[0].run: exactly one of command or argv is required"


def test_update_replaces_spec_atomically_and_patches_metadata():
    rpc = FakeTemplatesRPC()
    templates = Templates(rpc)
    template_obj = Template(id=TEMPLATE_ID, workspace_id="w", name="node-api")
    templates.update(template_obj, name="renamed", spec=_spec())
    _, req = rpc.requests[0]
    assert req.template_id == TEMPLATE_ID
    assert req.name == "renamed"
    assert req.HasField("builder_spec")
    with pytest.raises(ValueError, match="legacy template fields"):
        templates.update(template_obj, spec=_spec(), env={"A": "1"})
    templates.update(TEMPLATE_ID, tags=[])
    assert rpc.requests[-1][1].clear_tags is True


def test_follow_up_calls_accept_resource_objects_and_ids():
    rpc = FakeTemplatesRPC()
    templates = Templates(rpc)
    template_obj = Template(id=TEMPLATE_ID, workspace_id="w", name="node-api")
    build_obj = TemplateBuild(id=BUILD_ID, template_id=TEMPLATE_ID, state="PENDING")

    templates.get(template_obj)
    templates.build(template_obj)
    templates.delete(TEMPLATE_ID)
    rpc.build_states = [_build_proto(template_pb.TEMPLATE_BUILD_STATE_READY)]
    templates.get_build(build_obj)
    active = templates.list_active_builds(template_obj)
    templates.cancel_build(BUILD_ID)

    kinds = [kind for kind, _ in rpc.requests]
    assert kinds == [
        "get_template",
        "build_template",
        "delete_template",
        "get_template_build",
        "list_active_template_builds",
        "cancel_template_build",
    ]
    assert rpc.requests[0][1].template_id == TEMPLATE_ID
    assert rpc.requests[3][1].build_id == BUILD_ID
    assert rpc.requests[4][1].template_id == TEMPLATE_ID
    assert [build.state for build in active] == ["BUILDING", "PENDING"]

    with pytest.raises(ValueError):
        templates.get("   ")


def test_build_forwards_secrets_with_defensive_copy():
    rpc = FakeTemplatesRPC()
    templates = Templates(rpc)
    secrets = {"GITHUB_TOKEN": "token-1"}
    templates.build(TEMPLATE_ID, build_secrets=secrets)
    secrets["GITHUB_TOKEN"] = "mutated"
    _, req = rpc.requests[0]
    assert dict(req.build_secrets) == {"GITHUB_TOKEN": "token-1"}


def test_wait_build_replays_ordered_events_without_duplicates():
    building = _build_proto(template_pb.TEMPLATE_BUILD_STATE_BUILDING, events=["a", "b"])
    ready = _build_proto(
        template_pb.TEMPLATE_BUILD_STATE_READY,
        events=["a", "b", "c", "d"],
        with_image=True,
    )
    rpc = FakeTemplatesRPC(build_states=[building, ready])
    templates = Templates(rpc)
    seen = []
    result = templates.build(
        TEMPLATE_ID,
        wait_for_completion=True,
        on_event=lambda event: seen.append(event.data),
    )
    assert seen == ["a", "b", "c", "d"]
    assert result.state == "READY"
    assert result.image == Image(
        ref="acme/node-api",
        digest=DIGEST,
        digest_ref=f"acme/node-api@{DIGEST}",
        name="node-api",
        registry_image_id="0190a5a0-0000-7000-8000-000000000003",
        workspace_id="0190a5a0-0000-7000-8000-000000000001",
    )
    assert result.spec_hash == DIGEST


def test_wait_build_failure_raises_typed_error_with_final_build():
    failed = _build_proto(
        template_pb.TEMPLATE_BUILD_STATE_FAILED, failure="STEP_FAILED"
    )
    templates = Templates(FakeTemplatesRPC(build_states=[failed]))
    with pytest.raises(TemplateBuildFailedError) as err:
        templates.wait_build(BUILD_ID)
    assert err.value.build.state == "FAILED"
    assert err.value.build.failure.code == "STEP_FAILED"


def test_wait_build_container_image_failure_raises_typed_error_with_digest():
    failed = _build_proto(template_pb.TEMPLATE_BUILD_STATE_FAILED, failure="IMAGE_TOO_LARGE")
    failed.provenance.container_image_ref = "index.docker.io/library/ubuntu:24.04"
    failed.provenance.container_image_digest = DIGEST
    templates = Templates(FakeTemplatesRPC(build_states=[failed]))
    with pytest.raises(ContainerImageTooLargeError) as err:
        templates.wait_build(BUILD_ID)
    assert isinstance(err.value, TemplateBuildFailedError)
    assert err.value.code == "IMAGE_TOO_LARGE"
    assert err.value.build.provenance.container_image_ref == "index.docker.io/library/ubuntu:24.04"
    assert err.value.build.provenance.container_image_digest == DIGEST


def test_waited_build_preserves_local_timeout_error():
    templates = Templates(FakeTemplatesRPC())
    with pytest.raises(TimeoutError, match=BUILD_ID):
        templates.build(TEMPLATE_ID, wait_for_completion=True, timeout=0)


def test_wait_build_preserves_event_handler_error():
    templates = Templates(
        FakeTemplatesRPC(
            build_states=[
                _build_proto(template_pb.TEMPLATE_BUILD_STATE_BUILDING, events=["a"])
            ]
        )
    )

    def fail(_event):
        raise RuntimeError("handler failed")

    with pytest.raises(RuntimeError, match="handler failed"):
        templates.wait_build(BUILD_ID, on_event=fail)


def test_local_cancellation_never_cancels_remote_build():
    rpc = FakeTemplatesRPC(
        build_states=[_build_proto(template_pb.TEMPLATE_BUILD_STATE_BUILDING)]
    )
    templates = Templates(rpc)
    cancel = threading.Event()
    cancel.set()
    with pytest.raises(TemplateBuildWaitCancelledError):
        templates.wait_build(BUILD_ID, cancel_event=cancel)
    assert all(kind != "cancel_template_build" for kind, _ in rpc.requests)


def test_cancel_build_reaches_terminal_build():
    rpc = FakeTemplatesRPC()
    templates = Templates(rpc)
    build = templates.cancel_build(BUILD_ID)
    assert build.state == "FAILED"
    assert build.failure.code == "BUILD_CANCELLED"


def test_create_session_accepts_image_object_pinning_digest_ref():
    image = Image(
        ref="acme/node-api",
        digest=DIGEST,
        digest_ref=f"acme/node-api@{DIGEST}",
    )
    req = build_create_session_request(
        workspace_id="ws-1", image=image, wait_for_runtime=True
    )
    assert req.registry_ref == f"acme/node-api@{DIGEST}"
    assert req.wait_for_runtime is True
    untagged = build_create_session_request(
        workspace_id="ws-1", image=Image(ref="acme/node-api")
    )
    assert untagged.registry_ref == "acme/node-api"
    assert build_create_session_request(
        workspace_id="ws-1", image="acme/node-api:prod"
    ).registry_ref == "acme/node-api:prod"


async def test_async_templates_typed_flow_matches_sync():
    building = _build_proto(template_pb.TEMPLATE_BUILD_STATE_BUILDING, events=["a"])
    ready = _build_proto(
        template_pb.TEMPLATE_BUILD_STATE_READY, events=["a", "b"], with_image=True
    )
    rpc = AsyncFakeTemplatesRPC(build_states=[building, ready])
    templates = AsyncTemplates(rpc)

    created = await templates.create(
        workspace_id="0190a5a0-0000-7000-8000-000000000001",
        name="node-api",
        spec=_spec(),
    )
    assert created.spec == _spec()

    await templates.update(created, spec=_spec())

    seen = []

    async def on_event(event):
        seen.append(event.data)

    result = await templates.build(
        created, wait_for_completion=True, on_event=on_event
    )
    assert seen == ["a", "b"]
    assert result.image is not None and result.image.digest_ref == (
        f"acme/node-api@{DIGEST}"
    )

    active = await templates.list_active_builds(created)
    assert [build.state for build in active] == ["BUILDING", "PENDING"]

    cancelled = await templates.cancel_build(result)
    assert cancelled.state == "FAILED"


async def test_async_create_keeps_request_error_from_transport():
    violations = validate_pb2.Violations()
    violations.violations.add().field.elements.add(field_name="tags", index=0)
    raw = _validation_error(violations)
    transport_error = InvalidArgumentError("validation failed")
    transport_error.__cause__ = raw
    templates = AsyncTemplates(AsyncFakeTemplatesRPC(create_error=transport_error))
    with pytest.raises(InvalidArgumentError, match="^validation failed$") as err:
        await templates.create(name="node-api", spec=_spec())
    assert type(err.value) is InvalidArgumentError
    assert err.value.__cause__ is transport_error
    assert transport_error.__cause__ is raw


async def test_async_create_maps_server_spec_violations():
    templates = AsyncTemplates(
        AsyncFakeTemplatesRPC(create_error=_server_validation_error())
    )
    with pytest.raises(TemplateSpecValidationError) as err:
        await templates.create(
            workspace_id="0190a5a0-0000-7000-8000-000000000001",
            name="node-api",
            spec=_spec(),
        )
    assert err.value.violations == (
        "builderSpec.steps[0].run: exactly one of command or argv is required",
        "workdir: workdir must be absolute",
        "resources.cpuCores: out of range",
    )


async def test_async_local_cancellation_is_local_only():
    rpc = AsyncFakeTemplatesRPC(
        build_states=[_build_proto(template_pb.TEMPLATE_BUILD_STATE_BUILDING)]
    )
    templates = AsyncTemplates(rpc)
    cancel = threading.Event()
    cancel.set()
    with pytest.raises(TemplateBuildWaitCancelledError):
        await templates.wait_build(BUILD_ID, cancel_event=cancel)
    assert all(kind != "cancel_template_build" for kind, _ in rpc.requests)


async def test_async_waited_build_preserves_local_timeout_error():
    templates = AsyncTemplates(AsyncFakeTemplatesRPC())
    with pytest.raises(TimeoutError, match=BUILD_ID):
        await templates.build(TEMPLATE_ID, wait_for_completion=True, timeout=0)


async def test_async_wait_build_preserves_event_handler_error():
    templates = AsyncTemplates(
        AsyncFakeTemplatesRPC(
            build_states=[
                _build_proto(template_pb.TEMPLATE_BUILD_STATE_BUILDING, events=["a"])
            ]
        )
    )

    async def fail(_event):
        raise RuntimeError("handler failed")

    with pytest.raises(RuntimeError, match="handler failed"):
        await templates.wait_build(BUILD_ID, on_event=fail)


_DEPRECATED_SPEC_VERSION = template_pb.TemplateWarning(
    code=template_pb.TEMPLATE_WARNING_CODE_SPEC_VERSION_DEPRECATED,
    message="specVersion is deprecated",
)
_EXPECTED_WARNINGS = (
    SandboxWarning(
        code=SandboxWarningCode.SPEC_VERSION_DEPRECATED,
        message="specVersion is deprecated",
    ),
)


def test_template_calls_retain_and_emit_warnings():
    ready = _build_proto(template_pb.TEMPLATE_BUILD_STATE_READY, with_image=True)
    rpc = FakeTemplatesRPC(build_states=[ready], warnings=[_DEPRECATED_SPEC_VERSION])
    emitted = []
    client = Client(rpc=rpc, warning_handler=emitted.append)

    created = client.templates.create(name="node-api", spec=_spec())
    updated = client.templates.update(created, spec=_spec())
    build = client.templates.build(created)
    completed = client.templates.build(created, wait_for_completion=True)

    for result in (created, updated, build, completed):
        assert result.warnings == _EXPECTED_WARNINGS
    assert completed.state == "READY"
    assert emitted == list(_EXPECTED_WARNINGS) * 4


async def test_async_template_calls_retain_and_emit_warnings():
    ready = _build_proto(template_pb.TEMPLATE_BUILD_STATE_READY, with_image=True)
    rpc = AsyncFakeTemplatesRPC(
        build_states=[ready], warnings=[_DEPRECATED_SPEC_VERSION]
    )
    emitted = []
    client = AsyncClient(rpc=rpc, warning_handler=emitted.append)

    created = await client.templates.create(name="node-api", spec=_spec())
    updated = await client.templates.update(created, spec=_spec())
    build = await client.templates.build(created)
    completed = await client.templates.build(created, wait_for_completion=True)

    for result in (created, updated, build, completed):
        assert result.warnings == _EXPECTED_WARNINGS
    assert completed.state == "READY"
    assert emitted == list(_EXPECTED_WARNINGS) * 4


def test_template_warning_unknown_code_maps_to_unspecified():
    rpc = FakeTemplatesRPC(
        warnings=[template_pb.TemplateWarning(code=99, message="future warning")]
    )
    emitted = []
    created = Client(rpc=rpc, warning_handler=emitted.append).templates.create(
        name="node-api", spec=_spec()
    )
    assert created.warnings == (
        SandboxWarning(code=SandboxWarningCode.UNSPECIFIED, message="future warning"),
    )
    assert emitted == list(created.warnings)


def test_template_warning_default_handler_points_at_caller():
    rpc = FakeTemplatesRPC(warnings=[_DEPRECATED_SPEC_VERSION])
    client = Client(rpc=rpc)
    with pytest.warns(SandboxWarningNotification) as record:
        client.templates.create(name="node-api", spec=_spec())
    assert record[0].filename == __file__
