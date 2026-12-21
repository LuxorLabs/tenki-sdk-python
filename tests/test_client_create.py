from __future__ import annotations

import warnings
from datetime import datetime, timedelta, timezone

import pytest
from _parity import PARITY_VECTORS
from _fakes import FakeClientRPCError as FakeRPCError
from _fakes import FakeClientRPC as FakeRPC
from _fakes import (
    FakeControlRPC,
    _closable,
    _rpc_with_create_warning,
)
from _fakes import FakeRPCError as AsyncRPCError
from google.protobuf.duration_pb2 import Duration
from google.protobuf.timestamp_pb2 import Timestamp

from tenki_sandbox import (
    AsyncClient,
    AsyncSandbox,
    Client,
    EgressHttpRule,
    InvalidResourceConfigError,
    Sandbox,
    SandboxError,
    SandboxInfo,
    SandboxWarningCode,
    SandboxWarningNotification,
    SessionTerminatedError,
    TemplateSpec,
    WaitReadyFailedError,
)
from tenki_sandbox._convert import sandbox_info
from tenki_sandbox._pb import pb
from tenki_sandbox.client import _create_wait_timeout, build_create_session_request
from tenki_sandbox.warning import sandbox_warnings_from_proto


def test_create_maps_pythonic_options_without_wait():
    rpc = FakeRPC()
    client = Client(rpc=rpc)

    sandbox = client.create(
        wait=False,
        name="job",
        workspace_id="ws-1",
        cpu_cores=4,
        memory_mb=8192,
        disk_size_gb=20,
        env={"A": "B"},
        metadata={"purpose": "test"},
        tags=["Nightly", " gpu "],
        github_token="ghp_test",
        image="pub/polyglot:prod",
        wait_for_runtime=True,
        volumes=[{"volume_id": "vol-1", "mount_path": "/workspace/cache", "read_only": True}],
    )

    assert isinstance(sandbox, Sandbox)
    req = rpc.requests["create_session"][-1]
    assert req.name == "job"
    assert req.workspace_id == "ws-1"
    assert req.cpu_cores == 4
    assert req.env["A"] == "B"
    assert req.env["GH_TOKEN"] == "ghp_test"
    assert list(req.tags) == ["nightly", "gpu"]
    assert req.registry_ref == "pub/polyglot:prod"
    assert req.wait_ready is False
    assert req.wait_for_runtime is True
    assert req.volumes[0].readonly is True


def test_create_retains_and_emits_warnings_once():
    rpc = _rpc_with_create_warning(FakeRPC())
    emitted = []

    sandbox = Client(rpc=rpc, warning_handler=emitted.append).create(wait=False)

    assert sandbox.warnings[0].code == SandboxWarningCode.STICKY_OVERRIDES_MAX_DURATION
    assert sandbox.warnings[0].message == "sticky overrides max_duration"
    assert emitted == list(sandbox.warnings)


def test_create_default_warning_handler_is_safe_with_warnings_as_errors():
    rpc = _rpc_with_create_warning(FakeRPC())

    with warnings.catch_warnings():
        warnings.simplefilter("error", SandboxWarningNotification)
        sandbox = Client(rpc=rpc).create(wait=False)

    assert sandbox.warnings[0].message == "sticky overrides max_duration"


def test_create_default_warning_handler_uses_the_caller_module_for_filters():
    rpc = _rpc_with_create_warning(FakeRPC())

    with warnings.catch_warnings(record=True) as captured:
        warnings.filterwarnings("ignore", category=SandboxWarningNotification, module=__name__)
        Client(rpc=rpc).create(wait=False)

    assert not captured


def test_sandbox_create_default_warning_handler_uses_the_caller_module_and_owns_client(
    monkeypatch,
):
    rpc = _rpc_with_create_warning(FakeRPC())
    rpc.closed = False

    def close():
        rpc.closed = True

    rpc.close = close
    client = Client(rpc=rpc)
    monkeypatch.setattr("tenki_sandbox.client.Client", lambda **_kwargs: client)

    with warnings.catch_warnings(record=True) as captured:
        warnings.filterwarnings("ignore", category=SandboxWarningNotification, module=__name__)
        with Sandbox.create(wait=False) as sandbox:
            assert sandbox._client is client
            assert sandbox._owns_client
            assert sandbox.warnings[0].message == "sticky overrides max_duration"

    assert not captured
    assert rpc.closed


def test_sandbox_create_ignores_custom_warning_handler_errors(monkeypatch, caplog):
    rpc = _rpc_with_create_warning(FakeRPC())
    rpc.closed = False

    def close():
        rpc.closed = True

    def warning_handler(_warning):
        raise RuntimeError("handler failed")

    rpc.close = close
    client = Client(rpc=rpc, warning_handler=warning_handler)
    monkeypatch.setattr("tenki_sandbox.client.Client", lambda **_kwargs: client)

    with caplog.at_level("ERROR", logger="tenki_sandbox"):
        with Sandbox.create(wait=False) as sandbox:
            assert sandbox._client is client
            assert sandbox._owns_client
            assert sandbox.warnings[0].message == "sticky overrides max_duration"

    assert "sandbox warning handler failed" in caplog.messages
    assert rpc.closed


def test_create_default_warning_handler_and_suppression():
    rpc = _rpc_with_create_warning(FakeRPC())
    with pytest.warns(SandboxWarningNotification, match="sticky overrides max_duration"):
        Client(rpc=rpc).create(wait=False)

    with warnings.catch_warnings(record=True) as captured:
        warnings.simplefilter("always")
        Client(rpc=rpc, warning_handler=None).create(wait=False)
    assert not captured


def test_create_infers_workspace_from_api_key():
    rpc = FakeRPC()
    client = Client(rpc=rpc)

    client.create(wait=False)

    assert rpc.requests["create_session"][-1].workspace_id == ""


def test_list_drains_every_page():
    rpc = FakeRPC()
    client = Client(rpc=rpc)

    sandboxes = client.list()

    assert [sandbox.id for sandbox in sandboxes] == ["session-1", "session-2"]
    assert [req.page_token for req in rpc.requests["list_workspace_sandboxes"]] == [
        "",
        "next",
    ]


def test_create_preserves_outbound_policy_presence():
    rpc = FakeRPC()
    client = Client(rpc=rpc)

    client.create(workspace_id="ws-1", wait=False, allow_outbound=False)
    disabled = rpc.requests["create_session"][-1]
    assert disabled.HasField("allow_outbound")
    assert disabled.allow_outbound is False
    assert pb.CreateSessionRequest(allow_outbound=False).SerializeToString() == b"\x20\x00"

    client.create(workspace_id="ws-1", wait=False)
    defaulted = rpc.requests["create_session"][-1]
    assert defaulted.HasField("allow_outbound")
    assert defaulted.allow_outbound is True

    assert not pb.CreateSessionRequest().HasField("allow_outbound")


def test_create_preserves_inbound_policy_presence():
    rpc = FakeRPC()
    client = Client(rpc=rpc)

    client.create(workspace_id="ws-1", wait=False, allow_inbound=False)
    disabled = rpc.requests["create_session"][-1]
    assert disabled.HasField("allow_inbound")
    assert disabled.allow_inbound is False
    assert pb.CreateSessionRequest(allow_inbound=False).SerializeToString() == b"\x18\x00"

    client.create(workspace_id="ws-1", wait=False)
    defaulted = rpc.requests["create_session"][-1]
    assert defaulted.HasField("allow_inbound")
    assert defaulted.allow_inbound is True

    assert not pb.CreateSessionRequest().HasField("allow_inbound")


def test_create_sets_egress_only_when_allow_domains_or_allow_cidrs_given():
    rpc = FakeRPC()
    client = Client(rpc=rpc)

    client.create(
        workspace_id="ws-1",
        wait=False,
        allow_domains=["*.pypi.org", "**.sb.tenki.sh", "files.pythonhosted.org"],
        allow_cidrs=["10.0.0.0/8"],
    )
    with_egress = rpc.requests["create_session"][-1]
    assert with_egress.HasField("egress")
    assert list(with_egress.egress.allow_domains) == [
        "*.pypi.org",
        "**.sb.tenki.sh",
        "files.pythonhosted.org",
    ]
    assert list(with_egress.egress.allow_cidrs) == ["10.0.0.0/8"]
    assert (
        pb.CreateSessionRequest(
            egress=pb.SessionEgressPolicy(allow_domains=["*.pypi.org"])
        ).SerializeToString()
        == b"\x8a\x02\x0c\n\n*.pypi.org"
    )

    client.create(workspace_id="ws-1", wait=False)
    without_egress = rpc.requests["create_session"][-1]
    assert not without_egress.HasField("egress")
    assert not pb.CreateSessionRequest().HasField("egress")


def test_sandbox_info_reports_server_network_policy():
    info = sandbox_info(pb.SandboxSession(id="s", inbound_enabled=True, outbound_enabled=False))
    assert info.inbound_enabled is True
    assert info.outbound_enabled is False


def test_create_sets_https_interception_and_http_rules():
    rpc = FakeRPC()
    client = Client(rpc=rpc)

    client.create(
        workspace_id="ws-1",
        wait=False,
        allow_domains=["github.com"],
        intercept_https=True,
        http_rules=[
            EgressHttpRule(domains=("github.com",), methods=("GET", "HEAD")),
            EgressHttpRule(
                domains=("github.com",),
                methods=("POST",),
                path_regex=r"^/[^/]+/[^/]+(\.git)?/git-upload-pack$",
            ),
            EgressHttpRule(domains=("*",), path_prefix="/simple/"),
        ],
    )
    egress = rpc.requests["create_session"][-1].egress
    assert egress.intercept_https is True
    assert [list(rule.domains) for rule in egress.http_rules] == [["github.com"], ["github.com"], ["*"]]
    assert list(egress.http_rules[0].methods) == ["GET", "HEAD"]
    assert egress.http_rules[0].WhichOneof("path") is None
    assert egress.http_rules[1].regex == r"^/[^/]+/[^/]+(\.git)?/git-upload-pack$"
    assert egress.http_rules[2].WhichOneof("path") == "prefix"
    # Field numbers are the wire contract: intercept_https = 3, http_rules = 4, regex = 5.
    assert (
        pb.SessionEgressPolicy(
            intercept_https=True,
            http_rules=[pb.SessionEgressHttpRule(domains=["x"], regex="r")],
        ).SerializeToString()
        == b'\x18\x01"\x06\n\x01x*\x01r'
    )


def test_sandbox_create_forwards_https_interception_and_http_rules(monkeypatch):
    rpc = FakeRPC()
    client = Client(rpc=rpc)
    monkeypatch.setattr("tenki_sandbox.client.Client", lambda **_kwargs: client)

    Sandbox.create(
        wait=False,
        allow_domains=["github.com"],
        intercept_https=True,
        http_rules=[EgressHttpRule(domains=("github.com",), methods=("GET",))],
    )
    egress = rpc.requests["create_session"][-1].egress
    assert egress.intercept_https is True
    assert list(egress.http_rules[0].methods) == ["GET"]


def test_create_sends_egress_policy_names_next_to_inline_egress():
    rpc = FakeRPC()
    client = Client(rpc=rpc)

    client.create(
        workspace_id="ws-1",
        wait=False,
        egress_policies=["registries", "github-read"],
        allow_domains=["pypi.org"],
    )
    req = rpc.requests["create_session"][-1]
    assert list(req.egress_policies) == ["registries", "github-read"]
    assert list(req.egress.allow_domains) == ["pypi.org"]

    client.create(workspace_id="ws-1", wait=False, egress_policies=["registries"])
    names_only = rpc.requests["create_session"][-1]
    assert list(names_only.egress_policies) == ["registries"]
    assert not names_only.HasField("egress")
    # Field number 41 is the wire contract for egress_policies.
    assert (
        pb.CreateSessionRequest(egress_policies=["registries"]).SerializeToString() == b"\xca\x02\nregistries"
    )


def test_sandbox_create_forwards_egress_policies(monkeypatch):
    rpc = FakeRPC()
    client = Client(rpc=rpc)
    monkeypatch.setattr("tenki_sandbox.client.Client", lambda **_kwargs: client)

    Sandbox.create(wait=False, egress_policies=["registries"])
    assert list(rpc.requests["create_session"][-1].egress_policies) == ["registries"]


def test_sandbox_info_reports_egress_policy_names():
    info = sandbox_info(
        pb.SandboxSession(
            id="s",
            egress=pb.SessionEgressPolicy(allow_domains=["github.com", "pypi.org"]),
            egress_policies=["github-read", "registries"],
        )
    )
    assert info.egress.allow_domains == ("github.com", "pypi.org")
    assert info.egress.policy_names == ("github-read", "registries")
    assert sandbox_info(pb.SandboxSession(id="s")).egress.policy_names == ()


def test_create_rejects_http_rule_with_two_paths():
    rpc = FakeRPC()
    with pytest.raises(ValueError, match="only one of"):
        Client(rpc=rpc).create(
            workspace_id="ws-1",
            wait=False,
            allow_domains=["github.com"],
            intercept_https=True,
            http_rules=[EgressHttpRule(domains=("github.com",), path_exact="/a", path_prefix="/b")],
        )
    assert not rpc.requests.get("create_session")


def test_sandbox_info_reports_egress_policy():
    info = sandbox_info(
        pb.SandboxSession(
            id="s",
            egress=pb.SessionEgressPolicy(
                allow_domains=["*.pypi.org", "files.pythonhosted.org"],
                allow_cidrs=["10.0.0.0/8"],
            ),
        )
    )
    assert info.egress.allow_domains == ("*.pypi.org", "files.pythonhosted.org")
    assert info.egress.allow_cidrs == ("10.0.0.0/8",)

    unrestricted = sandbox_info(pb.SandboxSession(id="s"))
    assert unrestricted.egress.allow_domains == ()
    assert unrestricted.egress.allow_cidrs == ()
    assert unrestricted.egress.intercept_https is False
    assert unrestricted.egress.http_rules == ()

    intercepting = sandbox_info(
        pb.SandboxSession(
            id="s",
            egress=pb.SessionEgressPolicy(
                allow_domains=["github.com"],
                intercept_https=True,
                http_rules=[
                    pb.SessionEgressHttpRule(domains=["github.com"], methods=["POST"], regex="^/a$"),
                    pb.SessionEgressHttpRule(domains=["*"], exact="/b"),
                ],
            ),
        )
    )
    assert intercepting.egress.intercept_https is True
    assert intercepting.egress.http_rules == (
        EgressHttpRule(domains=("github.com",), methods=("POST",), path_regex="^/a$"),
        EgressHttpRule(domains=("*",), path_exact="/b"),
    )


def test_sandbox_info_reports_lifecycle_state():
    timeout_at = Timestamp()
    timeout_at.FromDatetime(datetime(2026, 8, 24, 12, tzinfo=timezone.utc))
    last_activity_at = Timestamp()
    last_activity_at.FromDatetime(datetime(2026, 8, 24, 11, 30, tzinfo=timezone.utc))
    paused_at = Timestamp()
    paused_at.FromDatetime(datetime(2026, 8, 24, 11, 45, tzinfo=timezone.utc))
    pause_expires_at = Timestamp()
    pause_expires_at.FromDatetime(datetime(2026, 8, 8, 11, 45, tzinfo=timezone.utc))

    info = sandbox_info(
        pb.SandboxSession(
            id="s",
            timeout_at=timeout_at,
            idle_timeout_minutes=30,
            last_activity_at=last_activity_at,
            paused_at=paused_at,
            pause_snapshot_id="snap-1",
            pause_retention=Duration(seconds=3600),
            pause_expires_at=pause_expires_at,
            last_resume_error="capacity unavailable",
            terminal_error="session cleanup failed",
        )
    )

    assert info.timeout_at == datetime(2026, 8, 24, 12, tzinfo=timezone.utc)
    assert info.idle_timeout_minutes == 30
    assert info.last_activity_at == datetime(2026, 8, 24, 11, 30, tzinfo=timezone.utc)
    assert info.paused_at == datetime(2026, 8, 24, 11, 45, tzinfo=timezone.utc)
    assert info.pause_snapshot_id == "snap-1"
    assert info.pause_retention == timedelta(hours=1)
    assert info.pause_expires_at == datetime(2026, 8, 8, 11, 45, tzinfo=timezone.utc)
    assert info.last_resume_error == "capacity unavailable"
    assert info.terminal_error == "session cleanup failed"


def test_sandbox_info_preserves_existing_positional_field_order():
    pause_expires_at = datetime(2026, 8, 24, 12, tzinfo=timezone.utc)

    info = SandboxInfo("s", "name", "PAUSED", "workspace", True, False, 2, 4096, 20, None, pause_expires_at)

    assert info.pause_expires_at == pause_expires_at
    assert info.idle_timeout_minutes is None


def test_create_surfaces_network_policy_on_info():
    client = Client(rpc=FakeRPC())

    info = client.create(workspace_id="ws-1", wait=False).info

    assert info.inbound_enabled is True
    assert info.outbound_enabled is True


def test_create_rejects_multiple_restore_sources():
    client = Client(rpc=FakeRPC())

    with pytest.raises(
        ValueError,
        match="only one of image, container_image, snapshot_id, or from_template_spec may be set",
    ):
        client.create(
            workspace_id="ws-1",
            wait=False,
            snapshot_id="snap-1",
            image="pub/polyglot:prod",
        )


_FROM_BASE_IMAGE_CONFLICT = "from_base_image cannot be combined with image, container_image, snapshot_id, or from_template_spec"


@pytest.mark.parametrize(
    ("name", "kwargs", "want"),
    [
        ("When_base_is_omitted_then_should_leave_from_base_image_unset", {}, (False, "", "sandbox-v2")),
        ("When_base_is_not_a_string_then_should_reject", {"from_base_image": 2}, "Not a valid sandbox base version"),
        (
            "When_base_has_surrounding_space_then_should_send_it_trimmed",
            {"from_base_image": " v2 "},
            (True, "v2", "sandbox-v2"),
        ),
        (
            "When_base_is_combined_with_an_image_then_should_reject",
            {"from_base_image": "v2", "image": "pub/polyglot:prod"},
            _FROM_BASE_IMAGE_CONFLICT,
        ),
        (
            "When_base_is_combined_with_a_snapshot_then_should_reject",
            {"from_base_image": "v2", "snapshot_id": "snap-1"},
            _FROM_BASE_IMAGE_CONFLICT,
        ),
        (
            "When_a_direct_runtime_has_an_unknown_base_then_should_reject",
            {"direct_runtime": TemplateSpec().from_base_image("v3").start("npm start")},
            "invalid template spec: base: Invalid sandbox base version. Valid options: 'v1', 'v2'",
        ),
        (
            "When_a_direct_runtime_sets_a_base_then_should_point_to_from_base_image",
            {"from_base_image": "v2", "direct_runtime": TemplateSpec().from_base_image("v2").start("npm start")},
            "direct_runtime accepts runtime settings only; configure launch image, base (from_base_image) and resources on create",
        ),
        (
            "When_base_is_combined_with_a_template_spec_then_should_reject",
            {"from_base_image": "v1", "from_template_spec": "8d995c1c-8e24-4b3a-a8ab-a00316357385"},
            _FROM_BASE_IMAGE_CONFLICT,
        ),
    ]
    + [
        (
            f"When_base_is_{case['from_base_image']}_then_should_{'send_it' if case['valid'] else 'reject'}",
            {"from_base_image": case["from_base_image"]},
            (True, case["from_base_image"], "sandbox-v2") if case["valid"] else "Not a valid sandbox base version",
        )
        for case in PARITY_VECTORS["create_bases"]
    ],
)
def test_create_from_base_image(name, kwargs, want, monkeypatch):
    rpc = FakeRPC()

    def create_session(req):
        rpc.requests["create_session"].append(req)
        return pb.CreateSessionResponse(
            session=pb.SandboxSession(
                id="session-1",
                state=pb.SESSION_STATE_RUNNING,
                owner_type="SERVICE",
                owner_id="self",
                base_image_id="sandbox-v2",
            )
        )

    monkeypatch.setattr(rpc, "create_session", create_session)
    client = Client(rpc=rpc)

    try:
        sandbox = client.create(workspace_id="ws-1", wait=False, **kwargs)
        req = rpc.requests["create_session"][-1]
        got = (req.HasField("base_image_version"), req.base_image_version, sandbox.base_image_id)
    except ValueError as err:
        got = str(err)

    assert got == want
    assert len(rpc.requests["create_session"]) == (0 if isinstance(want, str) else 1)


def test_create_from_template_spec_maps_setup_inputs():
    rpc = FakeRPC()
    client = Client(rpc=rpc)

    client.create(
        workspace_id="ws-1",
        wait=False,
        from_template_spec="8d995c1c-8e24-4b3a-a8ab-a00316357385",
        setup_env={"MODE": "dev"},
        setup_secrets={"GH_TOKEN": "secret"},
    )

    req = rpc.requests["create_session"][-1]
    assert req.template_spec_id == "8d995c1c-8e24-4b3a-a8ab-a00316357385"
    assert dict(req.setup_env) == {"MODE": "dev"}
    assert dict(req.setup_secrets) == {"GH_TOKEN": "secret"}
    assert not req.HasField("cpu_cores")
    assert not req.HasField("memory_mb")
    assert not req.HasField("disk_size_gb")


def test_create_from_template_spec_uses_long_default_wait_timeout():
    template_id = "8d995c1c-8e24-4b3a-a8ab-a00316357385"
    assert _create_wait_timeout(None, template_id) == 7200
    assert _create_wait_timeout(None, None) == 180
    assert _create_wait_timeout(60, template_id) == 60


def test_create_rejects_invalid_resources():
    client = Client(rpc=FakeRPC())

    client.create(workspace_id="ws-1", wait=False, cpu_cores=2, memory_mb=4096)

    with pytest.raises(InvalidResourceConfigError, match="cpu_cores must be between 1 and 128"):
        client.create(workspace_id="ws-1", wait=False, cpu_cores=129)

    with pytest.raises(InvalidResourceConfigError, match="memory_mb must be aligned to 2 MiB"):
        client.create(workspace_id="ws-1", wait=False, memory_mb=8089)

    with pytest.raises(InvalidResourceConfigError, match="disk_size_gb must be between 5 and 100"):
        client.create(workspace_id="ws-1", wait=False, disk_size_gb=3)


def test_create_wait_failure_preserves_closable_sandbox():
    rpc = FakeRPC()
    rpc.wait_states = [pb.SESSION_STATE_CREATING]

    with pytest.raises(WaitReadyFailedError) as exc_info:
        Client(rpc=rpc).create(workspace_id="ws-1", wait=True, timeout=0)

    assert exc_info.value.sandbox.id == "session-1"
    exc_info.value.sandbox.close()
    assert rpc.requests["terminate_session"][-1].session_id == "session-1"


def test_create_terminal_wait_failure_is_not_wrapped():
    rpc = FakeRPC()
    rpc.wait_states = [pb.SESSION_STATE_TERMINATED]

    with pytest.raises(RuntimeError, match="terminal state") as exc_info:
        Client(rpc=rpc).create(workspace_id="ws-1", wait=True, timeout=0)

    assert not isinstance(exc_info.value, WaitReadyFailedError)
    assert isinstance(exc_info.value, SessionTerminatedError)


def test_sandbox_create_closes_owned_client_when_create_fails(monkeypatch):
    rpc = _closable(FakeRPC())

    def boom(_req):
        raise FakeRPCError("UNAVAILABLE")

    rpc.create_session = boom
    client = Client(rpc=rpc)
    monkeypatch.setattr("tenki_sandbox.client.Client", lambda **_kwargs: client)

    with pytest.raises(SandboxError):
        Sandbox.create(wait=False)

    assert rpc.closed, "owned client leaked when create failed"


def test_sandbox_create_keeps_owned_client_open_for_wait_failure(monkeypatch):
    # The sandbox exists server-side and rides out on the error, so the caller
    # still needs a live channel to terminate it through.
    rpc = _closable(FakeRPC())

    def fail_wait(req, **kwargs):
        raise FakeRPCError("PERMISSION_DENIED")

    rpc.wait_session = fail_wait
    client = Client(rpc=rpc)
    monkeypatch.setattr("tenki_sandbox.client.Client", lambda **_kwargs: client)

    with pytest.raises(WaitReadyFailedError) as exc_info:
        Sandbox.create(wait=True, timeout=0)

    assert not rpc.closed
    with exc_info.value.sandbox as sandbox:
        assert sandbox._owns_client
    assert rpc.requests["terminate_session"][-1].session_id == "session-1"
    assert rpc.closed


def test_create_cleans_up_when_old_server_drops_public_egress():
    rpc = FakeRPC()
    rpc.create_session_with_public_egress = lambda req: pb.CreateSessionWithPublicEgressResponse(
        response=rpc.create_session(req.request)
    )
    client = Client(rpc=rpc)
    with pytest.raises(RuntimeError, match="does not support public egress"):
        client.create(public_egress={}, wait=False)
    assert len(rpc.requests["terminate_session"]) == 1


def test_create_does_not_allocate_without_public_egress_api_support():
    rpc = FakeRPC()

    def unsupported(req):
        raise FakeRPCError("UNIMPLEMENTED")

    rpc.create_session_with_public_egress = unsupported
    client = Client(rpc=rpc)
    with pytest.raises(SandboxError, match="UNIMPLEMENTED"):
        client.create(public_egress={}, wait=False)
    assert not rpc.requests["create_session"]
    assert not rpc.requests["terminate_session"]


def test_idle_timeout_minutes_warns_and_is_not_sent_on_the_wire():
    with pytest.warns(DeprecationWarning, match="idle_timeout_minutes is deprecated"):
        req = build_create_session_request(workspace_id="ws-1", idle_timeout_minutes=15)

    assert not req.HasField("idle_timeout_minutes")


def test_create_request_is_silent_when_idle_timeout_minutes_is_unset():
    with warnings.catch_warnings():
        warnings.simplefilter("error", DeprecationWarning)
        req = build_create_session_request(workspace_id="ws-1")

    assert not req.HasField("idle_timeout_minutes")


@pytest.mark.parametrize("denied", [False, True])
def test_guest_control_capability(denied):
    info = sandbox_info(pb.SandboxSession(id="synthetic-session", guest_control_denied=denied))
    assert info.guest_control_denied is denied
    for cls in (Sandbox, AsyncSandbox):
        sandbox = object.__new__(cls)
        sandbox._info = info
        assert sandbox.guest_control_denied is denied
        sandbox._info = SandboxInfo(id="synthetic-session")
        assert sandbox.guest_control_denied is False


FUTURE_ENUM_VALUE = 99


@pytest.mark.parametrize(
    ("session", "mode", "reason"),
    [
        (pb.SandboxSession(), "UNSPECIFIED", "UNSPECIFIED"),
        (pb.SandboxSession(network_mode=pb.SESSION_NETWORK_MODE_FULL), "FULL", "UNSPECIFIED"),
        (
            pb.SandboxSession(
                network_mode=pb.SESSION_NETWORK_MODE_RESTRICTED,
                network_restriction_reason=pb.SESSION_NETWORK_RESTRICTION_REASON_NEVER_PURCHASED,
            ),
            "RESTRICTED",
            "NEVER_PURCHASED",
        ),
        (
            pb.SandboxSession(network_mode=FUTURE_ENUM_VALUE, network_restriction_reason=FUTURE_ENUM_VALUE),
            "UNSPECIFIED",
            "UNSPECIFIED",
        ),
    ],
)
def test_sandbox_info_reads_the_network_mode(session, mode, reason):
    info = sandbox_info(session)

    assert info.network_mode == mode
    assert info.network_restriction_reason == reason


def test_restricted_network_warning_code():
    (warning,) = sandbox_warnings_from_proto(
        [pb.SandboxWarning(code=pb.SANDBOX_WARNING_CODE_RESTRICTED_NETWORK, message="restricted")]
    )

    assert warning.code == SandboxWarningCode.RESTRICTED_NETWORK


async def test_async_sandbox_create_forwards_https_interception_and_http_rules(monkeypatch):
    rpc = FakeControlRPC()
    client = AsyncClient(rpc=rpc)
    monkeypatch.setattr("tenki_sandbox.aio.client.AsyncClient", lambda **_kwargs: client)

    async with await AsyncSandbox.create(
        wait=False,
        allow_domains=["github.com"],
        intercept_https=True,
        http_rules=[EgressHttpRule(domains=("github.com",), methods=("POST",), path_prefix="/o/")],
    ):
        egress = rpc.requests["create_session"][-1].egress
        assert egress.intercept_https is True
        assert list(egress.http_rules[0].methods) == ["POST"]
        assert egress.http_rules[0].prefix == "/o/"

    with pytest.raises(ValueError, match="only one of"):
        await AsyncClient(rpc=FakeControlRPC()).create(
            wait=False,
            allow_domains=["github.com"],
            intercept_https=True,
            http_rules=[EgressHttpRule(domains=("github.com",), path_exact="/a", path_regex="b")],
        )


async def test_async_create_forwards_egress_policies(monkeypatch):
    rpc = FakeControlRPC()
    client = AsyncClient(rpc=rpc)
    await client.create(wait=False, egress_policies=["registries", "github-read"], allow_domains=["pypi.org"])
    req = rpc.requests["create_session"][-1]
    assert list(req.egress_policies) == ["registries", "github-read"]
    assert list(req.egress.allow_domains) == ["pypi.org"]

    monkeypatch.setattr("tenki_sandbox.aio.client.AsyncClient", lambda **_kwargs: client)
    async with await AsyncSandbox.create(wait=False, egress_policies=["registries"]):
        names_only = rpc.requests["create_session"][-1]
        assert list(names_only.egress_policies) == ["registries"]
        assert not names_only.HasField("egress")


async def test_async_create_retains_and_emits_warnings_once():
    rpc = _async_rpc_with_create_warning(FakeControlRPC())
    emitted = []

    sandbox = await AsyncClient(rpc=rpc, warning_handler=emitted.append).create(wait=False)

    assert sandbox.warnings[0].code == SandboxWarningCode.STICKY_OVERRIDES_MAX_DURATION
    assert emitted == list(sandbox.warnings)


async def test_async_create_default_warning_handler_is_safe_with_warnings_as_errors():
    rpc = _async_rpc_with_create_warning(FakeControlRPC())

    with warnings.catch_warnings():
        warnings.simplefilter("error", SandboxWarningNotification)
        sandbox = await AsyncClient(rpc=rpc).create(wait=False)

    assert sandbox.warnings[0].message == "sticky overrides max_duration"


async def test_async_create_default_warning_handler_uses_the_caller_module_for_filters():
    rpc = _async_rpc_with_create_warning(FakeControlRPC())

    with warnings.catch_warnings(record=True) as captured:
        warnings.filterwarnings("ignore", category=SandboxWarningNotification, module=__name__)
        await AsyncClient(rpc=rpc).create(wait=False)

    assert not captured


async def test_async_sandbox_create_default_warning_handler_uses_the_caller_module_and_owns_client(
    monkeypatch,
):
    rpc = _async_rpc_with_create_warning(FakeControlRPC())
    client = AsyncClient(rpc=rpc)
    monkeypatch.setattr("tenki_sandbox.aio.client.AsyncClient", lambda **_kwargs: client)

    with warnings.catch_warnings(record=True) as captured:
        warnings.filterwarnings("ignore", category=SandboxWarningNotification, module=__name__)
        async with await AsyncSandbox.create(wait=False) as sandbox:
            assert sandbox._client is client
            assert sandbox._owns_client
            assert sandbox.warnings[0].message == "sticky overrides max_duration"

    assert not captured
    assert rpc.closed


async def test_async_sandbox_create_ignores_custom_warning_handler_errors(monkeypatch, caplog):
    rpc = _async_rpc_with_create_warning(FakeControlRPC())

    def warning_handler(_warning):
        raise RuntimeError("handler failed")

    client = AsyncClient(rpc=rpc, warning_handler=warning_handler)
    monkeypatch.setattr("tenki_sandbox.aio.client.AsyncClient", lambda **_kwargs: client)

    with caplog.at_level("ERROR", logger="tenki_sandbox"):
        async with await AsyncSandbox.create(wait=False) as sandbox:
            assert sandbox._client is client
            assert sandbox._owns_client
            assert sandbox.warnings[0].message == "sticky overrides max_duration"

    assert "sandbox warning handler failed" in caplog.messages
    assert rpc.closed


async def test_async_create_default_warning_handler_and_suppression():
    rpc = _async_rpc_with_create_warning(FakeControlRPC())
    with pytest.warns(SandboxWarningNotification, match="sticky overrides max_duration"):
        await AsyncClient(rpc=rpc).create(wait=False)

    with warnings.catch_warnings(record=True) as captured:
        warnings.simplefilter("always")
        await AsyncClient(rpc=rpc, warning_handler=None).create(wait=False)
    assert not captured


def _async_rpc_with_create_warning(rpc):
    original_create = rpc.create_session

    async def create_session(req):
        response = await original_create(req)
        response.warnings.add(
            code=pb.SANDBOX_WARNING_CODE_STICKY_OVERRIDES_MAX_DURATION,
            message="sticky overrides max_duration",
        )
        return response

    rpc.create_session = create_session
    return rpc


async def test_async_create_skips_failed_data_plane_route():
    # A FAILED route carries a dead endpoint; must NOT be cached, so first use
    # re-bootstraps via CreateSessionCredential instead of routing to the corpse.
    rpc = FakeControlRPC(data_plane_endpoint="http://dead.test")
    rpc.create_route_status = pb.DATA_PLANE_ROUTE_STATUS_FAILED
    sandbox = await AsyncClient(rpc=rpc).create(workspace_id="ws-1", wait=False)
    assert sandbox._data_plane_rpc is None
    assert sandbox._data_plane_verified is False


async def test_async_create_binds_verified_data_plane_route():
    rpc = FakeControlRPC(data_plane_endpoint="http://data-plane.test")
    rpc.create_route_status = pb.DATA_PLANE_ROUTE_STATUS_VERIFIED
    sandbox = await AsyncClient(rpc=rpc).create(workspace_id="ws-1", wait=False)
    assert sandbox._data_plane_rpc is not None
    assert sandbox._data_plane_verified is True


async def test_async_sandbox_update_normalizes_tags():
    rpc = FakeControlRPC()
    sb = await AsyncClient(rpc=rpc).create(workspace_id="ws-1", wait=False)

    await sb.update(tags=["  Nightly ", "GPU", "  "])
    req = rpc.requests["update_session"][-1]
    assert list(req.tags) == ["nightly", "gpu"]
    assert req.clear_tags is False

    await sb.update(tags=["   "])  # all-whitespace normalizes to empty -> clear
    req = rpc.requests["update_session"][-1]
    assert list(req.tags) == []
    assert req.clear_tags is True


async def test_async_sandbox_update_maps_max_duration_with_sticky_false():
    rpc = FakeControlRPC()
    sandbox = await AsyncClient(rpc=rpc).create(wait=False)

    await sandbox.update(sticky=False, max_duration=90.5)

    req = rpc.requests["update_session"][-1]
    assert req.HasField("sticky")
    assert req.sticky is False
    assert req.max_duration.seconds == 90
    assert req.max_duration.nanos == 500_000_000


@pytest.mark.parametrize("max_duration", [0, -1])
async def test_async_sandbox_update_rejects_nonpositive_max_duration_before_rpc(
    max_duration,
):
    rpc = FakeControlRPC()
    sandbox = await AsyncClient(rpc=rpc).create(wait=False)

    with pytest.raises(ValueError, match="max_duration must be greater than zero"):
        await sandbox.update(sticky=False, max_duration=max_duration)

    assert "update_session" not in rpc.requests


async def test_async_sandbox_update_requires_sticky_with_max_duration_before_rpc():
    rpc = FakeControlRPC()
    sandbox = await AsyncClient(rpc=rpc).create(wait=False)

    with pytest.raises(ValueError, match="sticky must be set when max_duration is provided"):
        await sandbox.update(max_duration=90)

    assert "update_session" not in rpc.requests


async def test_async_sandbox_update_retains_warnings_and_is_safe_with_warnings_as_errors():
    rpc = FakeControlRPC()
    original_update = rpc.update_session

    async def update_session(req):
        response = await original_update(req)
        response.warnings.add(
            code=pb.SANDBOX_WARNING_CODE_STICKY_OVERRIDES_IDLE_TIMEOUT,
            message="sticky overrides idle timeout",
        )
        return response

    rpc.update_session = update_session
    sandbox = await AsyncClient(rpc=rpc).create(wait=False)

    with warnings.catch_warnings():
        warnings.simplefilter("error", SandboxWarningNotification)
        await sandbox.update(sticky=True)

    assert sandbox.warnings[-1].code == SandboxWarningCode.STICKY_OVERRIDES_IDLE_TIMEOUT
    assert sandbox.warnings[-1].message == "sticky overrides idle timeout"


async def test_async_sandbox_update_ignores_custom_warning_handler_errors(caplog):
    rpc = FakeControlRPC()
    original_update = rpc.update_session

    async def update_session(req):
        response = await original_update(req)
        response.warnings.add(
            code=pb.SANDBOX_WARNING_CODE_MAX_DURATION_CAPPED,
            message="max duration capped",
        )
        return response

    def warning_handler(_warning):
        raise RuntimeError("handler failed")

    rpc.update_session = update_session
    sandbox = await AsyncClient(rpc=rpc, warning_handler=warning_handler).create(wait=False)
    with caplog.at_level("ERROR", logger="tenki_sandbox"):
        await sandbox.update(sticky=False)

    assert sandbox.warnings[-1].code == SandboxWarningCode.MAX_DURATION_CAPPED
    assert "sandbox warning handler failed" in caplog.messages


@pytest.mark.asyncio
async def test_async_sandbox_create_closes_owned_client_when_create_fails(monkeypatch):
    rpc = FakeControlRPC()

    async def boom(_req):
        raise AsyncRPCError("UNAVAILABLE")

    rpc.create_session = boom
    client = AsyncClient(rpc=rpc)
    monkeypatch.setattr("tenki_sandbox.aio.client.AsyncClient", lambda **_kwargs: client)

    with pytest.raises(SandboxError):
        await AsyncSandbox.create(wait=False)

    assert rpc.closed, "owned client leaked when create failed"


@pytest.mark.parametrize(
    ("name", "proto", "want"),
    [
        ("When_an_older_server_sends_no_base_then_should_map_an_empty_base", pb.SandboxSession(id="session-1"), ("", "", "")),
        (
            "When_the_server_returns_a_base_then_should_map_it",
            pb.SandboxSession(id="session-1", base_image_id="sandbox-v2"),
            ("sandbox-v2", "sandbox-v2", "sandbox-v2"),
        ),
    ],
)
def test_sandbox_info_base_image_id(name, proto, want):
    info = sandbox_info(proto)

    sandboxes = [object.__new__(cls) for cls in (Sandbox, AsyncSandbox)]
    for sandbox in sandboxes:
        sandbox._info = info
    assert (info.base_image_id, *(sandbox.base_image_id for sandbox in sandboxes)) == want
