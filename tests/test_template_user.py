import json

import pytest

from tenki_sandbox import TemplateSpec
from tenki_sandbox.errors import TemplateSpecValidationError


def test_user_sets_the_default_user_and_root_steps():
    spec = (
        TemplateSpec()
        .run("useradd -m -u 1002 user", user="root")
        .run(["make"])
        .user("user")
    )
    spec.validate()
    proto = spec.to_proto()
    assert proto.user == "user"
    assert proto.steps[0].run.user == "root"
    assert proto.steps[1].run.user == ""
    assert TemplateSpec().to_proto().user == ""


def test_user_round_trips_through_json():
    spec = TemplateSpec.from_json(
        json.dumps(
            {
                "specVersion": "sandbox.template.v1",
                "base": {"image": "sandbox-v2"},
                "user": "1000",
                "steps": [{"run": {"command": "id", "user": "root"}}],
            }
        )
    )
    proto = spec.to_proto()
    assert proto.user == "1000"
    assert proto.steps[0].run.user == "root"
    assert TemplateSpec.from_json(spec.to_json()).to_proto() == proto


def test_user_mirrors_the_proto_constraints():
    spec = TemplateSpec().run("id", user="user").user("Bad User")
    with pytest.raises(TemplateSpecValidationError) as excinfo:
        spec.validate()
    fields = {violation.split(":", 1)[0] for violation in excinfo.value.violations}
    assert "user" in fields
    assert "steps[0].run.user" in fields
    for user in ("user", "_svc", "1000", "a-b_c"):
        TemplateSpec().user(user).validate()
    with pytest.raises(TemplateSpecValidationError):
        TemplateSpec().user("x" * 33).validate()
    for user in (" ", " user ", "007", "2147483648"):
        with pytest.raises(TemplateSpecValidationError):
            TemplateSpec().user(user).validate()
    TemplateSpec().user("2147483647").validate()
    # A trailing newline from JSON input is not a valid account name.
    spec = TemplateSpec.from_json(
        '{"specVersion": "sandbox.template.v1", "base": {"image": "sandbox-v2"}, "user": "user\\n"}'
    )
    with pytest.raises(TemplateSpecValidationError):
        spec.validate()
