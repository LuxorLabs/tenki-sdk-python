from __future__ import annotations

import dataclasses
import threading
import time
import warnings
from datetime import datetime, timedelta, timezone

import pytest
from _client_metadata import EXPECTED_CLIENT_METADATA
from google.protobuf.duration_pb2 import Duration
from google.protobuf.timestamp_pb2 import Timestamp

import tenki_sandbox
from tenki_sandbox import (
    Client,
    CommandTimeoutError,
    EgressHttpRule,
    InvalidAuthTokenError,
    InvalidResourceConfigError,
    InvalidStateError,
    MissingAuthTokenError,
    PauseFailedError,
    PauseWaitCancelledError,
    PermissionDeniedError,
    ResumeFailedError,
    ResumeWaitCancelledError,
    ResumeWaitTimeoutError,
    Sandbox,
    SandboxInfo,
    SandboxError,
    SandboxWarningCode,
    SandboxWarningNotification,
    SessionTerminatedError,
    SnapshotNotFoundError,
    TemplateRuntimeFailedError,
    UnauthorizedError,
    UnavailableError,
    WaitReadyFailedError,
)
from tenki_sandbox._convert import sandbox_info
from tenki_sandbox._pb import pb, template_pb
from tenki_sandbox._transport import (
    GrpcConfig,
    GrpcSandboxRPC,
    auth_metadata,
    grpc_target,
    resolve_gateway_url,
)
from tenki_sandbox.client import _create_wait_timeout
from tenki_sandbox.constants import SDK_VERSION
from tenki_sandbox.data_plane import _DataPlaneEndpointHints
from tenki_sandbox.models import VolumeMount


def test_client_requires_auth_without_injected_rpc(monkeypatch):
    monkeypatch.delenv("TENKI_AUTH_TOKEN", raising=False)
    monkeypatch.delenv("TENKI_API_KEY", raising=False)
    monkeypatch.delenv("LUXOR_AUTH_TOKEN", raising=False)
    monkeypatch.delenv("LUXOR_API_KEY", raising=False)

    with pytest.raises(MissingAuthTokenError):
        Client()


def test_data_plane_endpoint_hint_resolution_is_singleflight():
    hints = _DataPlaneEndpointHints()
    calls = 0
    calls_lock = threading.Lock()

    def resolve():
        nonlocal calls
        with calls_lock:
            calls += 1
        time.sleep(0.02)
        return "https://node.test"

    results = []
    threads = [
        threading.Thread(
            target=lambda: results.append(hints.resolve(resolve))
        )
        for _ in range(8)
    ]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join()

    assert calls == 1
    assert results == ["https://node.test"] * 8


def test_data_plane_endpoint_hint_waiters_retry_resolver_failure():
    hints = _DataPlaneEndpointHints()
    calls = 0
    calls_lock = threading.Lock()

    def resolve():
        nonlocal calls
        with calls_lock:
            calls += 1
            call = calls
        time.sleep(0.02)
        if call == 1:
            raise RuntimeError("transient resolver failure")
        return "https://node.test"

    results = []

    def run():
        try:
            results.append(hints.resolve(resolve))
        except Exception as err:
            results.append(err)

    threads = [threading.Thread(target=run) for _ in range(8)]
    for thread in threads:
        thread.start()
    for thread in threads:
        thread.join()

    assert calls == 2
    assert sum(isinstance(result, RuntimeError) for result in results) == 1
    assert results.count("https://node.test") == 7


def test_data_plane_endpoint_hints_are_isolated_per_session():
    first = _DataPlaneEndpointHints()
    second = _DataPlaneEndpointHints()
    first.remember("https://first.test")
    second.remember("https://second.test")

    assert first.current() == "https://first.test"
    assert second.current() == "https://second.test"

    first.clear()
    assert first.current() == ""


def test_client_sandboxes_isolate_data_plane_endpoint_hints():
    client = Client(rpc=FakeRPC())
    first = client.create(wait=False)
    second = client.create(wait=False)

    first._data_plane_endpoint_hints.remember("https://node.test")

    assert second._data_plane_endpoint_hints.current() == ""


def test_renew_data_plane_rejects_failed_route_endpoint():
    rpc = FakeRPC()
    rpc.create_session_credential = lambda _req: pb.CreateSessionCredentialResponse(
        data_plane_endpoint="https://dead.test",
        route_status=pb.DATA_PLANE_ROUTE_STATUS_FAILED,
    )
    sandbox = Client(rpc=rpc).create(wait=False)

    assert sandbox._renew_data_plane() == ""
    assert sandbox._data_plane_rpc is None


def test_refresh_hinted_data_plane_keeps_hint_after_failed_renewal():
    rpc = FakeRPC()
    rpc.create_session_credential = lambda _req: pb.CreateSessionCredentialResponse(
        data_plane_endpoint="https://dead.test",
        route_status=pb.DATA_PLANE_ROUTE_STATUS_FAILED,
    )
    sandbox = Client(rpc=rpc).create(wait=False)
    data_plane = object()
    sandbox._data_plane_rpc = data_plane
    sandbox._data_plane_from_hint = True

    sandbox._refresh_hinted_data_plane(data_plane)

    assert sandbox._data_plane_from_hint is True


def test_ensure_data_plane_discards_rpc_after_serving_failure():
    class FailingDataPlaneRPC:
        closed = False

        def ensure_serving(self, _session_id):
            raise FakeRPCError("UNAVAILABLE")

        def close(self):
            self.closed = True

    class CredentialManager:
        stopped = False

        def stop(self):
            self.stopped = True

    sandbox = Client(rpc=FakeRPC()).create(wait=False)
    data_plane = FailingDataPlaneRPC()
    credentials = CredentialManager()
    sandbox._data_plane_rpc = data_plane
    sandbox._data_plane_credentials = credentials

    with pytest.raises(SandboxError):
        sandbox._ensure_data_plane()

    assert data_plane.closed is True
    assert credentials.stopped is True
    assert sandbox._data_plane_rpc is None


@pytest.mark.parametrize("auth_token", ["ory_st_test", "cookie:session-token"])
@pytest.mark.parametrize("rpc", [None, object()])
def test_client_rejects_invalid_auth_tokens(auth_token, rpc):
    with pytest.raises(InvalidAuthTokenError):
        Client(auth_token=auth_token, rpc=rpc)


def test_invalid_auth_token_is_unauthorized_error():
    assert issubclass(InvalidAuthTokenError, UnauthorizedError)


@pytest.mark.parametrize("rpc", [None, object()])
def test_client_accepts_api_key_as_an_alias_for_auth_token(rpc, monkeypatch):
    monkeypatch.delenv("TENKI_AUTH_TOKEN", raising=False)
    monkeypatch.delenv("TENKI_API_KEY", raising=False)
    monkeypatch.delenv("LUXOR_AUTH_TOKEN", raising=False)
    monkeypatch.delenv("LUXOR_API_KEY", raising=False)

    assert Client(api_key="tk_alias", rpc=rpc).auth_token == "tk_alias"
    assert Client(auth_token="tk_same", api_key="tk_same", rpc=rpc).auth_token == "tk_same"


def test_auth_token_wins_over_the_api_key_alias():
    assert Client(auth_token="tk_one", api_key="tk_two", rpc=object()).auth_token == "tk_one"


def test_api_key_alias_is_validated_like_auth_token(monkeypatch):
    monkeypatch.delenv("TENKI_AUTH_TOKEN", raising=False)
    monkeypatch.delenv("TENKI_API_KEY", raising=False)
    monkeypatch.delenv("LUXOR_AUTH_TOKEN", raising=False)
    monkeypatch.delenv("LUXOR_API_KEY", raising=False)

    with pytest.raises(InvalidAuthTokenError):
        Client(api_key="ory_st_test", rpc=object())


def test_api_key_alias_takes_precedence_over_the_environment(monkeypatch):
    monkeypatch.setenv("TENKI_AUTH_TOKEN", "tk_env")

    assert Client(api_key="tk_explicit", rpc=object()).auth_token == "tk_explicit"


@pytest.mark.parametrize("blank", ["", "   ", "\t\n"])
def test_blank_credentials_count_as_absent(blank, monkeypatch):
    """Whitespace-only values must behave like "" - no spurious conflict, env still wins."""
    monkeypatch.delenv("TENKI_API_KEY", raising=False)
    monkeypatch.delenv("LUXOR_AUTH_TOKEN", raising=False)
    monkeypatch.delenv("LUXOR_API_KEY", raising=False)
    monkeypatch.setenv("TENKI_AUTH_TOKEN", "tk_env")

    assert Client(auth_token="tk_real", api_key=blank, rpc=object()).auth_token == "tk_real"
    assert Client(auth_token=blank, api_key="tk_real", rpc=object()).auth_token == "tk_real"
    assert Client(auth_token=blank, rpc=object()).auth_token == "tk_env"
    assert Client(api_key=blank, rpc=object()).auth_token == "tk_env"


def test_padded_credentials_are_trimmed_not_conflicting(rpc=None):
    assert Client(auth_token=" tk_same ", api_key="tk_same", rpc=object()).auth_token == "tk_same"


def test_auth_metadata_and_grpc_target_are_provider_friendly():
    assert auth_metadata(" tk_test ") == (
        ("authorization", "Bearer tk_test"),
        *EXPECTED_CLIENT_METADATA.items(),
    )
    assert grpc_target("https://api.tenki.cloud") == ("api.tenki.cloud:443", True)
    assert grpc_target("http://localhost:8090") == ("localhost:8090", False)
    assert grpc_target("localhost:8090") == ("localhost:8090", True)


def test_sync_transport_closes_without_a_background_connectivity_monitor(monkeypatch):
    import grpc

    from tenki_sandbox._internal.proto.tenki.sandbox.v1 import sandbox_pb2_grpc

    class Channel:
        closed = False

        def close(self):
            self.closed = True

    channel = Channel()

    def unexpected_monitor(_channel):
        raise AssertionError("unused connectivity monitors race with channel.close()")

    channel_options = []

    def new_channel(_target, options=None):
        channel_options.append(dict(options or ()))
        return channel

    monkeypatch.setattr(grpc, "insecure_channel", new_channel)
    monkeypatch.setattr(grpc, "channel_ready_future", unexpected_monitor)
    monkeypatch.setattr(sandbox_pb2_grpc, "SandboxServiceStub", lambda candidate: object())

    rpc = GrpcSandboxRPC(
        GrpcConfig(base_url="http://localhost:8090", auth_token="tk_test")
    )

    assert rpc._channel is channel
    rpc.close()
    assert channel.closed is True


def test_gateway_url_derivation_preserves_port_and_overrides():
    assert (
        resolve_gateway_url(None, "https://api.tenki.cloud")
        == "wss://sandbox-gateway.tenki.cloud"
    )
    assert (
        resolve_gateway_url(None, "https://api.tenki.lab:4443")
        == "wss://sandbox-gateway.tenki.lab:4443"
    )
    assert (
        resolve_gateway_url(None, "http://localhost:8090")
        == "ws://sandbox-gateway.localhost:8090"
    )
    assert (
        resolve_gateway_url(None, "localhost:8090")
        == "wss://sandbox-gateway.localhost:8090"
    )
    assert (
        resolve_gateway_url("ws://gateway.example", "http://localhost:8090")
        == "ws://gateway.example"
    )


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
        volumes=[
            {"volume_id": "vol-1", "mount_path": "/workspace/cache", "read_only": True}
        ],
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
        warnings.filterwarnings(
            "ignore", category=SandboxWarningNotification, module=__name__
        )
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
        warnings.filterwarnings(
            "ignore", category=SandboxWarningNotification, module=__name__
        )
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
    info = sandbox_info(
        pb.SandboxSession(id="s", inbound_enabled=True, outbound_enabled=False)
    )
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
    assert pb.CreateSessionRequest(egress_policies=["registries"]).SerializeToString() == b"\xca\x02\nregistries"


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

    info = SandboxInfo(
        "s", "name", "PAUSED", "workspace", True, False, 2, 4096, 20, None, pause_expires_at
    )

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
        match="only one of image, snapshot_id, or from_template_spec may be set",
    ):
        client.create(
            workspace_id="ws-1",
            wait=False,
            snapshot_id="snap-1",
            image="pub/polyglot:prod",
        )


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

    with pytest.raises(
        InvalidResourceConfigError, match="cpu_cores must be between 1 and 128"
    ):
        client.create(workspace_id="ws-1", wait=False, cpu_cores=129)

    with pytest.raises(
        InvalidResourceConfigError, match="memory_mb must be aligned to 2 MiB"
    ):
        client.create(workspace_id="ws-1", wait=False, memory_mb=8089)

    with pytest.raises(
        InvalidResourceConfigError, match="disk_size_gb must be between 5 and 100"
    ):
        client.create(workspace_id="ws-1", wait=False, disk_size_gb=3)


def test_sandbox_context_closes_unless_detached():
    rpc = FakeRPC()
    client = Client(rpc=rpc)

    with client.create(workspace_id="ws-1", wait=False) as sandbox:
        assert sandbox.id == "session-1"

    assert rpc.requests["terminate_session"][-1].session_id == "session-1"

    with client.create(workspace_id="ws-1", wait=False) as sandbox:
        sandbox.detach()

    assert len(rpc.requests["terminate_session"]) == 1


def test_pause_and_resume_reset_data_plane():
    rpc = FakeRPC()
    client = Client(rpc=rpc)
    sandbox = client.create(workspace_id="ws-1", wait=False)

    paused_credential, paused_rpc = _prime_data_plane(sandbox)
    rpc.get_states = [pb.SESSION_STATE_PAUSED]
    sandbox.pause()
    assert sandbox.state == "PAUSED"
    assert getattr(rpc.requests["pause_session"][-1], "async") is True
    assert len(rpc.requests["get_session"]) == 1
    assert paused_credential.stopped is True
    assert paused_rpc.closed is True
    assert sandbox._data_plane_credentials is None
    assert sandbox._data_plane_rpc is None
    assert sandbox._data_plane_verified is False

    sandbox.pause_async()
    assert sandbox.state == "PAUSING"
    assert getattr(rpc.requests["pause_session"][-1], "async") is True

    resumed_credential, resumed_rpc = _prime_data_plane(sandbox)
    sandbox.resume()
    assert sandbox.state == "RUNNING"
    assert getattr(rpc.requests["resume_session"][-1], "async") is False
    assert resumed_credential.stopped is True
    assert resumed_rpc.closed is True
    assert sandbox._data_plane_credentials is None
    assert sandbox._data_plane_rpc is None
    assert sandbox._data_plane_verified is False

    sandbox.resume_async()
    assert sandbox.state == "RESUMING"
    assert getattr(rpc.requests["resume_session"][-1], "async") is True


def test_resume_raises_resume_failed_error_when_resume_does_not_land():
    class FailedResumeRPC(FakeRPC):
        def resume_session(self, req):
            self.requests["resume_session"].append(req)
            raise FakeDetailedRPCError(
                "ABORTED", "resume failed, session is PAUSED: restore timed out"
            )

    sandbox = Client(rpc=FailedResumeRPC()).create(workspace_id="ws-1", wait=False)

    with pytest.raises(ResumeFailedError, match="restore timed out"):
        sandbox.resume()


def test_resume_raises_resume_wait_timeout_error_at_deadline():
    class SlowResumeRPC(FakeRPC):
        def resume_session(self, req):
            self.requests["resume_session"].append(req)
            raise FakeDetailedRPCError("DEADLINE_EXCEEDED", "Deadline Exceeded")

    sandbox = Client(rpc=SlowResumeRPC()).create(workspace_id="ws-1", wait=False)

    with pytest.raises(ResumeWaitTimeoutError, match="may still be resuming") as exc_info:
        sandbox.resume()
    assert isinstance(exc_info.value, TimeoutError)
    with pytest.raises(CommandTimeoutError):
        sandbox.resume_async()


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


def test_wait_ready_uses_stream_until_running():
    rpc = FakeRPC()
    rpc.wait_states = [pb.SESSION_STATE_CREATING, pb.SESSION_STATE_RUNNING]
    client = Client(rpc=rpc)

    sandbox = client.create(workspace_id="ws-1", wait=True, timeout=2)

    assert sandbox.state == "RUNNING"
    assert rpc.requests["create_session"][-1].wait_ready is False
    assert len(rpc.requests["wait_session"]) == 1
    assert len(rpc.requests["get_session"]) == 0


def test_runtime_wait_keeps_server_held_create():
    rpc = FakeRPC()

    Client(rpc=rpc).create(workspace_id="ws-1", wait=True, wait_for_runtime=True, timeout=2)

    req = rpc.requests["create_session"][-1]
    assert req.wait_ready is True
    assert req.wait_for_runtime is True


def test_wait_ready_primes_data_plane_from_stream():
    rpc = FakeRPC()
    rpc.wait_data_plane_endpoint = "http://data-plane.test"
    rpc.wait_data_plane_credential = pb.SessionCredential(
        credential="wait-session-credential"
    )
    rpc.wait_route_status = pb.DATA_PLANE_ROUTE_STATUS_VERIFIED
    sandbox = Client(rpc=rpc).create(workspace_id="ws-1", wait=True, timeout=2)

    assert sandbox._data_plane_rpc is not None
    assert sandbox._data_plane_credentials.current() == "wait-session-credential"
    assert sandbox._data_plane_verified is True


def test_wait_ready_falls_back_to_poll_when_stream_unimplemented():
    rpc = FakeRPC()
    rpc.wait_unimplemented = True
    rpc.get_states = [pb.SESSION_STATE_RUNNING]
    sandbox = Client(rpc=rpc).create(workspace_id="ws-1", wait=False)

    sandbox.wait_ready(timeout=1)

    assert sandbox.state == "RUNNING"
    assert len(rpc.requests["wait_session"]) == 1
    assert len(rpc.requests["get_session"]) == 1


@pytest.mark.parametrize("code,message,recover", [
    ('UNIMPLEMENTED', 'not implemented', True),
    ('UNAVAILABLE', 'service unavailable', True),
    ('DEADLINE_EXCEEDED', 'upstream deadline', True),
    ('INTERNAL', 'REFUSED_STREAM', True),
    ('INTERNAL', 'GOAWAY', True),
    ('INTERNAL', 'stream reset', True),
    ('INTERNAL', 'stream error', True),
    ('INTERNAL', 'NGHTTP2_INTERNAL_ERROR', True),
    ('INTERNAL', 'ECONNRESET', True),
    ('INTERNAL', 'connection reset by peer', True),
    ('INTERNAL', 'socket hang up', True),
    ('INTERNAL', 'unexpected EOF', True),
    ('INTERNAL', 'stream closed before headers', True),
    ('INTERNAL', 'server closed', True),
    ('INTERNAL', 'transport closing', True),
    ('INTERNAL', 'upstream request timeout', True),
    ('ABORTED', 'REFUSED_STREAM', True),
    ('ABORTED', 'GOAWAY', True),
    ('ABORTED', 'stream reset', True),
    ('ABORTED', 'stream error', True),
    ('ABORTED', 'NGHTTP2_INTERNAL_ERROR', True),
    ('ABORTED', 'ECONNRESET', True),
    ('ABORTED', 'connection reset by peer', True),
    ('ABORTED', 'socket hang up', True),
    ('ABORTED', 'unexpected EOF', True),
    ('ABORTED', 'stream closed before headers', True),
    ('ABORTED', 'server closed', True),
    ('ABORTED', 'transport closing', True),
    ('ABORTED', 'upstream request timeout', True),
    ('UNKNOWN', 'REFUSED_STREAM', True),
    ('UNKNOWN', 'GOAWAY', True),
    ('UNKNOWN', 'stream reset', True),
    ('UNKNOWN', 'stream error', True),
    ('UNKNOWN', 'NGHTTP2_INTERNAL_ERROR', True),
    ('UNKNOWN', 'ECONNRESET', True),
    ('UNKNOWN', 'connection reset by peer', True),
    ('UNKNOWN', 'socket hang up', True),
    ('UNKNOWN', 'unexpected EOF', True),
    ('UNKNOWN', 'stream closed before headers', True),
    ('UNKNOWN', 'server closed', True),
    ('UNKNOWN', 'transport closing', True),
    ('UNKNOWN', 'upstream request timeout', True),
    ('PERMISSION_DENIED', 'NGHTTP2_INTERNAL_ERROR', False),
    ('UNAUTHENTICATED', 'NGHTTP2_INTERNAL_ERROR', False),
    ('CANCELLED', 'NGHTTP2_INTERNAL_ERROR', True),
    ('INTERNAL', 'Received RST_STREAM with error code 2', True),
    ('UNKNOWN', 'Stream removed', True),
    ('UNKNOWN', 'Socket closed', True),
    ('INTERNAL', 'protocol error: missing status', True),
    ('UNKNOWN', 'protocol error: no Grpc-Status trailer: unexpected EOF', True),
    ('INTERNAL', 'http2: client connection lost', True),
    ('INTERNAL', 'http2: timeout awaiting response headers', True),
    ('CANCELLED', 'http/2 stream closed with error code CANCEL (0x8)', True),
    ('INVALID_ARGUMENT', 'protocol error: incomplete envelope: http2: server sent GOAWAY and closed the connection', True),
    ('INVALID_ARGUMENT', 'invalid session id', False),
    ('CANCELLED', 'application failure', False),
    ('RESOURCE_EXHAUSTED', 'http/2 connection closed with error code ENHANCE_YOUR_CALM (0xb), too_many_pings, doubled the interval', True),
    ('RESOURCE_EXHAUSTED', 'REFUSED_STREAM', True),
    ('PERMISSION_DENIED', 'GOAWAY', True),
    ('RESOURCE_EXHAUSTED', 'rate limit exceeded', False),
    ('INTERNAL', 'http2: client conn is closed', True),
    ('INVALID_ARGUMENT', 'NGHTTP2_INTERNAL_ERROR', False),
    ('RESOURCE_EXHAUSTED', 'NGHTTP2_INTERNAL_ERROR', False),
    ('NOT_FOUND', 'NGHTTP2_INTERNAL_ERROR', False),
    ('INTERNAL', 'application failure', False),
    ('ABORTED', 'application failure', False),
    ('UNKNOWN', 'application failure', False),
])
def test_wait_ready_transport_recovery(code, message, recover):
    class BrokenWaitRPC(FakeRPC):
        def wait_session(self, req, **kwargs):
            error = FakeRPCError(code)
            error.args = (message,)
            raise error

    rpc = BrokenWaitRPC()
    rpc.get_states = [pb.SESSION_STATE_RUNNING]
    sandbox = Client(rpc=rpc).create(workspace_id="ws-1", wait=False)
    if recover:
        sandbox.wait_ready(timeout=1)
        assert sandbox.state == "RUNNING"
        assert len(rpc.requests["get_session"]) == 1
    else:
        with pytest.raises(Exception):
            sandbox.wait_ready(timeout=1)
        assert not rpc.requests.get("get_session")


def test_wait_paused_reaches_paused():
    rpc = FakeRPC()
    rpc.get_states = [pb.SESSION_STATE_PAUSING, pb.SESSION_STATE_PAUSED]
    sandbox = Client(rpc=rpc).create(workspace_id="ws-1", wait=False)

    sandbox.wait_paused(timeout=5)

    assert sandbox.state == "PAUSED"


def test_wait_paused_retries_not_found(monkeypatch):
    rpc = FakeRPC()
    rpc.get_states = [pb.SESSION_STATE_PAUSED]
    get_session = rpc.get_session
    calls = 0

    def get_session_after_replica_lag(req):
        nonlocal calls
        calls += 1
        if calls == 1:
            raise FakeRPCError("NOT_FOUND")
        return get_session(req)

    rpc.get_session = get_session_after_replica_lag
    sandbox = Client(rpc=rpc).create(workspace_id="ws-1", wait=False)
    monkeypatch.setattr("tenki_sandbox.sandbox.time.sleep", lambda _duration: None)

    sandbox.wait_paused(timeout=5)

    assert sandbox.state == "PAUSED"
    assert calls == 2


@pytest.mark.parametrize("timeout", [0, -1])
def test_wait_paused_nonpositive_timeout_waits_until_paused(monkeypatch, timeout):
    rpc = FakeRPC()
    rpc.get_states = [pb.SESSION_STATE_PAUSING, pb.SESSION_STATE_PAUSED]
    sandbox = Client(rpc=rpc).create(workspace_id="ws-1", wait=False)
    monkeypatch.setattr("tenki_sandbox.sandbox.time.sleep", lambda _duration: None)

    sandbox.wait_paused(timeout=timeout)

    assert sandbox.state == "PAUSED"


def test_wait_paused_unbounded_can_be_cancelled():
    rpc = FakeRPC()
    sandbox = Client(rpc=rpc).create(workspace_id="ws-1", wait=False)
    cancel = threading.Event()
    cancel.set()

    with pytest.raises(PauseWaitCancelledError, match="cancelled locally"):
        sandbox.wait_paused(timeout=0, cancel_event=cancel)

    assert rpc.requests["get_session"] == []


def test_wait_paused_raises_when_pause_rolls_back():
    rpc = FakeRPC()
    rpc.get_states = [pb.SESSION_STATE_PAUSING, pb.SESSION_STATE_RUNNING]
    sandbox = Client(rpc=rpc).create(workspace_id="ws-1", wait=False)

    with pytest.raises(PauseFailedError):
        sandbox.wait_paused(timeout=5)


def test_pause_skips_polling_when_host_pauses_synchronously():
    rpc = FakeRPC()
    sandbox = Client(rpc=rpc).create(workspace_id="ws-1", wait=False)

    def pause_session(req):
        rpc.requests["pause_session"].append(req)
        return pb.PauseSessionResponse(session=_session(pb.SESSION_STATE_PAUSED))

    rpc.pause_session = pause_session
    sandbox.pause()

    assert sandbox.state == "PAUSED"
    assert getattr(rpc.requests["pause_session"][-1], "async") is True
    assert rpc.requests["get_session"] == []


def test_pause_polls_until_paused(monkeypatch):
    rpc = FakeRPC()
    rpc.get_states = [pb.SESSION_STATE_PAUSING, pb.SESSION_STATE_PAUSED]
    sandbox = Client(rpc=rpc).create(workspace_id="ws-1", wait=False)
    monkeypatch.setattr("tenki_sandbox.sandbox.time.sleep", lambda _duration: None)

    sandbox.pause()

    assert sandbox.state == "PAUSED"
    assert len(rpc.requests["pause_session"]) == 1
    assert len(rpc.requests["get_session"]) == 2


def test_pause_surfaces_rollback_as_pause_failed(monkeypatch):
    rpc = FakeRPC()
    rpc.get_states = [pb.SESSION_STATE_PAUSING, pb.SESSION_STATE_RUNNING]
    sandbox = Client(rpc=rpc).create(workspace_id="ws-1", wait=False)
    monkeypatch.setattr("tenki_sandbox.sandbox.time.sleep", lambda _duration: None)

    with pytest.raises(PauseFailedError):
        sandbox.pause()


def _flaky_get_session(rpc, first_error):
    get_session = rpc.get_session
    calls = []

    def get_session_through_gateway(req):
        calls.append(req)
        if len(calls) == 1:
            raise first_error
        return get_session(req)

    rpc.get_session = get_session_through_gateway
    return calls


def test_pause_keeps_polling_through_an_unavailable_poll(monkeypatch):
    rpc = FakeRPC()
    rpc.get_states = [pb.SESSION_STATE_PAUSED]
    calls = _flaky_get_session(rpc, _rpc_error("UNAVAILABLE", "HTTP status 503 Service Unavailable"))
    sandbox = Client(rpc=rpc).create(workspace_id="ws-1", wait=False)
    monkeypatch.setattr("tenki_sandbox.sandbox.time.sleep", lambda _duration: None)

    sandbox.pause()

    assert sandbox.state == "PAUSED"
    assert len(calls) == 2


def test_wait_paused_fails_fast_on_other_poll_errors(monkeypatch):
    rpc = FakeRPC()
    calls = _flaky_get_session(rpc, _rpc_error("PERMISSION_DENIED", "denied"))
    sandbox = Client(rpc=rpc).create(workspace_id="ws-1", wait=False)
    monkeypatch.setattr("tenki_sandbox.sandbox.time.sleep", lambda _duration: None)

    with pytest.raises(PermissionDeniedError, match="denied"):
        sandbox.wait_paused(timeout=5)

    assert len(calls) == 1


def _script_resume(rpc, outcomes):
    def resume_session(req):
        rpc.requests["resume_session"].append(req)
        outcome = outcomes.pop(0)
        if isinstance(outcome, Exception):
            raise outcome
        return pb.ResumeSessionResponse(session=_session(outcome))

    rpc.resume_session = resume_session


def _fake_resume_clock(monkeypatch):
    from types import SimpleNamespace
    import tenki_sandbox.sandbox as module

    now = [0.0]
    sleeps = []

    def sleep(seconds):
        sleeps.append(seconds)
        now[0] += seconds

    monkeypatch.setattr(module, "time", SimpleNamespace(monotonic=lambda: now[0], sleep=sleep))
    return sleeps


def test_resume_retries_unavailable_with_backoff(monkeypatch):
    rpc = FakeRPC()
    sandbox = Client(rpc=rpc).create(workspace_id="ws-1", wait=False)
    torn_down = "paused source is still being torn down, retry shortly"
    _script_resume(
        rpc,
        [
            _rpc_error("UNAVAILABLE", torn_down),
            _rpc_error("UNAVAILABLE", torn_down),
            pb.SESSION_STATE_RUNNING,
        ],
    )
    sleeps = _fake_resume_clock(monkeypatch)
    credential, data_plane = _prime_data_plane(sandbox)

    sandbox.resume()

    assert sandbox.state == "RUNNING"
    assert len(rpc.requests["resume_session"]) == 3
    assert sleeps == [1.0, 2.0]
    assert credential.stopped is True and data_plane.closed is True


def test_resume_raises_last_unavailable_after_budget(monkeypatch):
    rpc = FakeRPC()
    sandbox = Client(rpc=rpc).create(workspace_id="ws-1", wait=False)
    _script_resume(rpc, [_rpc_error("UNAVAILABLE", f"torn down #{n}") for n in range(100)])
    sleeps = _fake_resume_clock(monkeypatch)

    with pytest.raises(UnavailableError) as exc_info:
        sandbox.resume()

    attempts = len(rpc.requests["resume_session"])
    assert str(exc_info.value) == f"torn down #{attempts - 1}"
    assert exc_info.value.retryable is True
    assert sleeps[:5] == [1.0, 2.0, 4.0, 5.0, 5.0]
    assert max(sleeps) == 5.0
    assert sum(sleeps) == 60.0


def test_resume_raises_non_retryable_errors_immediately(monkeypatch):
    rpc = FakeRPC()
    sandbox = Client(rpc=rpc).create(workspace_id="ws-1", wait=False)
    _script_resume(rpc, [_rpc_error("PERMISSION_DENIED", "denied")])
    sleeps = _fake_resume_clock(monkeypatch)

    with pytest.raises(PermissionDeniedError, match="denied"):
        sandbox.resume()

    assert len(rpc.requests["resume_session"]) == 1
    assert sleeps == []


def _session_sequence(rpc, *sessions):
    queue = list(sessions)

    def get_session(req):
        rpc.requests["get_session"].append(req)
        return pb.GetSessionResponse(session=queue.pop(0) if queue else sessions[-1])

    rpc.get_session = get_session


def test_wait_resumed_reaches_running(monkeypatch):
    rpc = FakeRPC()
    rpc.get_states = [pb.SESSION_STATE_RESUMING, pb.SESSION_STATE_RUNNING]
    sandbox = Client(rpc=rpc).create(workspace_id="ws-1", wait=False)
    monkeypatch.setattr("tenki_sandbox.sandbox.time.sleep", lambda _duration: None)

    sandbox.wait_resumed(timeout=5)

    assert sandbox.state == "RUNNING"


def test_wait_resumed_treats_concurrent_pause_as_landed(monkeypatch):
    rpc = FakeRPC()
    rpc.get_states = [
        pb.SESSION_STATE_RESUMING,
        pb.SESSION_STATE_PAUSING,
        pb.SESSION_STATE_PAUSED,
    ]
    sandbox = Client(rpc=rpc).create(workspace_id="ws-1", wait=False)
    monkeypatch.setattr("tenki_sandbox.sandbox.time.sleep", lambda _duration: None)

    sandbox.wait_resumed(timeout=5)

    assert sandbox.state == "PAUSING"


def test_wait_resumed_raises_resume_failed_error_with_last_resume_error(monkeypatch):
    rpc = FakeRPC()
    resuming = _session(pb.SESSION_STATE_RESUMING)
    resuming.paused_at.seconds = 1_700_000_000
    reverted = _session(pb.SESSION_STATE_PAUSED)
    reverted.paused_at.seconds = 1_700_000_000
    reverted.last_resume_error = "restore timed out"
    _session_sequence(rpc, resuming, reverted)
    sandbox = Client(rpc=rpc).create(workspace_id="ws-1", wait=False)
    monkeypatch.setattr("tenki_sandbox.sandbox.time.sleep", lambda _duration: None)

    with pytest.raises(ResumeFailedError, match="reverted to PAUSED: restore timed out"):
        sandbox.wait_resumed(timeout=5)


def test_wait_resumed_ignores_stale_pausing_read_before_resuming(monkeypatch):
    rpc = FakeRPC()
    stale = _session(pb.SESSION_STATE_PAUSING)
    resuming = _session(pb.SESSION_STATE_RESUMING)
    resuming.paused_at.seconds = 1_700_000_000
    reverted = _session(pb.SESSION_STATE_PAUSED)
    reverted.paused_at.seconds = 1_700_000_000
    reverted.last_resume_error = "restore timed out"
    _session_sequence(rpc, stale, resuming, reverted)
    sandbox = Client(rpc=rpc).create(workspace_id="ws-1", wait=False)
    monkeypatch.setattr("tenki_sandbox.sandbox.time.sleep", lambda _duration: None)

    with pytest.raises(ResumeFailedError, match="restore timed out"):
        sandbox.wait_resumed(timeout=5)


def test_wait_resumed_treats_pause_between_polls_as_landed(monkeypatch):
    rpc = FakeRPC()
    resuming = _session(pb.SESSION_STATE_RESUMING)
    resuming.paused_at.seconds = 1_700_000_000
    repaused = _session(pb.SESSION_STATE_PAUSED)
    repaused.paused_at.seconds = 1_700_003_600
    _session_sequence(rpc, resuming, repaused)
    sandbox = Client(rpc=rpc).create(workspace_id="ws-1", wait=False)
    monkeypatch.setattr("tenki_sandbox.sandbox.time.sleep", lambda _duration: None)

    sandbox.wait_resumed(timeout=5)

    assert sandbox.state == "PAUSED"


def test_wait_resumed_reports_revert_after_snapshot_migration_as_failure(monkeypatch):
    rpc = FakeRPC()
    resuming = _session(pb.SESSION_STATE_RESUMING)
    resuming.paused_at.seconds = 1_700_000_000
    resuming.pause_snapshot_id = "restored-snapshot"
    migrated = _session(pb.SESSION_STATE_PAUSED)
    migrated.paused_at.seconds = 1_700_000_000
    migrated.pause_snapshot_id = "migrated-snapshot"
    _session_sequence(rpc, resuming, migrated)
    sandbox = Client(rpc=rpc).create(workspace_id="ws-1", wait=False)
    monkeypatch.setattr("tenki_sandbox.sandbox.time.sleep", lambda _duration: None)

    with pytest.raises(ResumeFailedError):
        sandbox.wait_resumed(timeout=5)


def test_wait_resumed_tolerates_stale_paused_read_before_resuming(monkeypatch):
    rpc = FakeRPC()
    rpc.get_states = [
        pb.SESSION_STATE_PAUSED,
        pb.SESSION_STATE_RESUMING,
        pb.SESSION_STATE_RUNNING,
    ]
    sandbox = Client(rpc=rpc).create(workspace_id="ws-1", wait=False)
    monkeypatch.setattr("tenki_sandbox.sandbox.time.sleep", lambda _duration: None)

    sandbox.wait_resumed(timeout=5)

    assert sandbox.state == "RUNNING"


def test_wait_resumed_raises_on_terminal_state(monkeypatch):
    rpc = FakeRPC()
    rpc.get_states = [pb.SESSION_STATE_TERMINATED]
    sandbox = Client(rpc=rpc).create(workspace_id="ws-1", wait=False)
    monkeypatch.setattr("tenki_sandbox.sandbox.time.sleep", lambda _duration: None)

    with pytest.raises(RuntimeError, match="terminal state"):
        sandbox.wait_resumed(timeout=5)


@pytest.mark.parametrize("timeout", [0, -1])
def test_wait_resumed_nonpositive_timeout_fails_fast(timeout):
    rpc = FakeRPC()
    sandbox = Client(rpc=rpc).create(workspace_id="ws-1", wait=False)

    with pytest.raises(ResumeWaitTimeoutError, match="to resume"):
        sandbox.wait_resumed(timeout=timeout)

    assert rpc.requests["get_session"] == []


def test_wait_resumed_can_be_cancelled():
    rpc = FakeRPC()
    sandbox = Client(rpc=rpc).create(workspace_id="ws-1", wait=False)
    cancel = threading.Event()
    cancel.set()

    with pytest.raises(ResumeWaitCancelledError, match="cancelled locally"):
        sandbox.wait_resumed(timeout=5, cancel_event=cancel)

    assert rpc.requests["get_session"] == []


def test_wait_ready_stream_preserves_terminal_state_error_type():
    rpc = FakeRPC()
    rpc.wait_states = [pb.SESSION_STATE_TERMINATING]
    sandbox = Client(rpc=rpc).create(workspace_id="ws-1", wait=False)

    with pytest.raises(RuntimeError, match="terminal state"):
        sandbox.wait_ready(timeout=1)


@pytest.mark.parametrize("path", ["stream", "poll", "paused"])
def test_terminal_state_waits_raise_session_terminated_error(path):
    rpc = FakeRPC()
    rpc.wait_states = [pb.SESSION_STATE_TERMINATING]
    rpc.wait_unimplemented = path == "poll"
    rpc.get_states = [pb.SESSION_STATE_TERMINATED]
    sandbox = Client(rpc=rpc).create(workspace_id="ws-1", wait=False)

    with pytest.raises(SessionTerminatedError) as exc_info:
        if path == "paused":
            sandbox.wait_paused(timeout=1)
        else:
            sandbox.wait_ready(timeout=1)

    state = "TERMINATING" if path == "stream" else "TERMINATED"
    assert str(exc_info.value) == f"sandbox entered terminal state: {state}"
    assert isinstance(exc_info.value, RuntimeError)
    assert exc_info.value.retryable is True


def test_public_error_exports_are_importable():
    for name in [
        "VolumeNotFoundError",
        "VolumeInUseError",
        "VolumeSyncPendingError",
        "SnapshotNotFoundError",
        "TemplateNotFoundError",
        "TemplateExistsError",
        "TemplateBuildFailedError",
        "TemplateBuildInProgressError",
        "TemplateRuntimeFailedError",
        "WaitReadyFailedError",
        "PauseFailedError",
        "PauseWaitCancelledError",
        "InvalidStateError",
        "InvalidArgumentError",
        "UnavailableError",
        "InvalidAuthTokenError",
        "StreamClosedError",
        "CapabilityUnavailableError",
        "PrimitiveTimeoutError",
    ]:
        assert getattr(tenki_sandbox, name)


def test_template_runtime_failure_preserves_running_sandbox():
    from google.protobuf.any_pb2 import Any

    from tenki_sandbox.errors import _grpc_status_message_class, map_rpc_error

    failure = pb.TemplateRuntimeFailure(
        session=pb.SandboxSession(
            id="session-1",
            state=pb.SESSION_STATE_RUNNING,
            runtime_state=template_pb.TEMPLATE_RUNTIME_STATE_FAILED,
        ),
        reason="runtime readiness deadline exceeded",
    )
    packed = Any()
    packed.Pack(failure)
    status = _grpc_status_message_class()(
        code=9,
        message="template runtime failed",
        details=[packed],
    )
    err = FakeRuntimeError(status.SerializeToString())

    mapped = map_rpc_error(err)
    assert isinstance(mapped, TemplateRuntimeFailedError)
    assert mapped.reason == "runtime readiness deadline exceeded"
    assert mapped.sandbox.id == "session-1"
    assert mapped.sandbox.state == "RUNNING"
    assert mapped.sandbox.runtime_state == "FAILED"


@pytest.mark.asyncio
async def test_runtime_failure_cleans_up_missing_public_egress():
    from types import SimpleNamespace

    from google.protobuf.any_pb2 import Any
    from tenki_sandbox.aio.client import AsyncClient
    from tenki_sandbox.errors import _grpc_status_message_class

    packed = Any()
    packed.Pack(pb.TemplateRuntimeFailure(session=pb.SandboxSession(id="session-1", state=pb.SESSION_STATE_RUNNING)))
    status = _grpc_status_message_class()(code=9, message="template runtime failed", details=[packed])
    terminated = []

    def fail(_request):
        raise FakeRuntimeError(status.SerializeToString())

    def terminate(request):
        terminated.append(request.session_id)

    def sync_rpc():
        return SimpleNamespace(create_session_with_public_egress=fail, terminate_session=terminate)

    async def async_fail(request):
        fail(request)

    async def async_terminate(request):
        terminate(request)

    with pytest.raises(RuntimeError, match="does not support public egress"):
        Client(rpc=sync_rpc()).create(public_egress={"tcp_ports": [443]}, wait=False)
    with pytest.raises(RuntimeError, match="does not support public egress"):
        await AsyncClient(rpc=SimpleNamespace(create_session_with_public_egress=async_fail, terminate_session=async_terminate)).create(
            public_egress={"tcp_ports": [443]}, wait=False
        )
    assert terminated == ["session-1", "session-1"]


def test_volume_attach_detach_updates_frozen_info():
    rpc = FakeRPC()
    sandbox = Client(rpc=rpc).create(workspace_id="ws-1", wait=False)

    sandbox.attach_volume("vol-1", "/workspace/cache", read_only=True)
    assert sandbox.info.volume_mounts == (
        VolumeMount(volume_id="vol-1", mount_path="/workspace/cache", read_only=True),
    )

    sandbox.detach_volume("vol-1", wait=0)
    assert sandbox.info.volume_mounts == ()
    assert rpc.requests["attach_volume"][-1].volume.volume_id == "vol-1"
    assert rpc.requests["detach_volume"][-1].volume_id == "vol-1"


def test_volume_detach_waits_past_historical_detached_attachment():
    rpc = FakeRPC()
    sandbox = Client(rpc=rpc).create(workspace_id="ws-1", wait=False)
    sandbox._info = dataclasses.replace(
        sandbox.info,
        volume_mounts=(
            VolumeMount(volume_id="vol-1", mount_path="/data", state="DETACHED"),
            VolumeMount(volume_id="vol-1", mount_path="/data", state="SYNC_PENDING"),
        ),
    )

    assert sandbox._is_volume_detached("vol-1") is False
    sandbox._info = dataclasses.replace(
        sandbox.info,
        volume_mounts=tuple(
            dataclasses.replace(mount, state="DETACHED")
            for mount in sandbox.info.volume_mounts
        ),
    )
    assert sandbox._is_volume_detached("vol-1") is True


class FakeRPCError(Exception):
    def __init__(self, code_name: str):
        super().__init__(code_name)
        self._code_name = code_name

    def code(self):
        return type("Code", (), {"name": self._code_name})()


class FakeDetailedRPCError(FakeRPCError):
    def __init__(self, code_name: str, details: str):
        super().__init__(code_name)
        self._details = details

    def details(self):
        return self._details


class FakeRuntimeError(Exception):
    def __init__(self, status: bytes):
        super().__init__("template runtime failed")
        self._status = status

    def code(self):
        return type("Code", (), {"name": "FAILED_PRECONDITION"})()

    def details(self):
        return "template runtime failed"

    def trailing_metadata(self):
        return (("grpc-status-details-bin", self._status),)


class FakeDataPlaneCredential:
    stopped = False

    def stop(self):
        self.stopped = True


class FakeDataPlaneRPC:
    closed = False

    def close(self):
        self.closed = True


def _prime_data_plane(sandbox):
    credential = FakeDataPlaneCredential()
    rpc = FakeDataPlaneRPC()
    sandbox._data_plane_credentials = credential
    sandbox._data_plane_rpc = rpc
    sandbox._data_plane_verified = True
    return credential, rpc


class FakeRPC:
    def __init__(self):
        self.requests = {
            "create_session": [],
            "get_session": [],
            "wait_session": [],
            "terminate_session": [],
            "pause_session": [],
            "resume_session": [],
            "attach_volume": [],
            "detach_volume": [],
            "list_workspace_sandboxes": [],
        }
        self.get_states = [pb.SESSION_STATE_RUNNING]
        self.wait_states = [pb.SESSION_STATE_RUNNING]
        self.wait_unimplemented = False
        self.wait_data_plane_endpoint = ""
        self.wait_data_plane_credential = None
        self.wait_route_status = pb.DATA_PLANE_ROUTE_STATUS_UNSPECIFIED

    def create_session(self, req):
        self.requests["create_session"].append(req)
        return pb.CreateSessionResponse(session=_session(pb.SESSION_STATE_CREATING))

    def get_session(self, req):
        self.requests["get_session"].append(req)
        state = self.get_states.pop(0) if self.get_states else pb.SESSION_STATE_RUNNING
        return pb.GetSessionResponse(session=_session(state))

    def list_workspace_sandboxes(self, req):
        self.requests["list_workspace_sandboxes"].append(req)
        if req.page_token == "next":
            return pb.ListWorkspaceSandboxesResponse(
                sessions=[_session(sid="session-2")]
            )
        return pb.ListWorkspaceSandboxesResponse(
            sessions=[_session()], next_page_token="next"
        )

    def wait_session(self, req, **kwargs):
        self.requests["wait_session"].append(req)
        if self.wait_unimplemented:
            raise FakeRPCError("UNIMPLEMENTED")
        for state in self.wait_states:
            yield pb.WaitSessionResponse(
                session=_session(state),
                data_plane_endpoint=(
                    self.wait_data_plane_endpoint
                    if state == pb.SESSION_STATE_RUNNING
                    else ""
                ),
                credential=(
                    self.wait_data_plane_credential
                    if state == pb.SESSION_STATE_RUNNING
                    else None
                ),
                route_status=(
                    self.wait_route_status
                    if state == pb.SESSION_STATE_RUNNING
                    else pb.DATA_PLANE_ROUTE_STATUS_UNSPECIFIED
                ),
            )

    def terminate_session(self, req):
        self.requests["terminate_session"].append(req)
        return pb.TerminateSessionResponse(
            session=_session(pb.SESSION_STATE_TERMINATED)
        )

    def pause_session(self, req):
        self.requests["pause_session"].append(req)
        state = pb.SESSION_STATE_PAUSING if getattr(req, "async") else pb.SESSION_STATE_PAUSED
        return pb.PauseSessionResponse(session=_session(state))

    def resume_session(self, req):
        self.requests["resume_session"].append(req)
        state = pb.SESSION_STATE_RESUMING if getattr(req, "async") else pb.SESSION_STATE_RUNNING
        return pb.ResumeSessionResponse(session=_session(state))

    def attach_volume(self, req):
        self.requests["attach_volume"].append(req)
        return pb.AttachVolumeResponse()

    def detach_volume(self, req):
        self.requests["detach_volume"].append(req)
        return pb.DetachVolumeResponse()


def _rpc_with_create_warning(rpc):
    original_create = rpc.create_session

    def create_session(req):
        response = original_create(req)
        response.warnings.add(
            code=pb.SANDBOX_WARNING_CODE_STICKY_OVERRIDES_MAX_DURATION,
            message="sticky overrides max_duration",
        )
        return response

    rpc.create_session = create_session
    return rpc


def _session(state=pb.SESSION_STATE_RUNNING, sid="session-1"):
    return pb.SandboxSession(
        id=sid,
        state=state,
        owner_type="SERVICE",
        owner_id="self",
        name="test",
        workspace_id="ws-1",
        inbound_enabled=True,
        outbound_enabled=True,
    )


def _closable(rpc):
    rpc.closed = False

    def close():
        rpc.closed = True

    rpc.close = close
    return rpc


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


@pytest.mark.parametrize("elapsed", [0.75, 1.25])
def test_wait_ready_preserves_remaining_budget(monkeypatch, elapsed):
    from types import SimpleNamespace
    from unittest.mock import Mock
    import tenki_sandbox.sandbox as module

    rpc = FakeRPC()
    sandbox = Client(rpc=rpc).create(workspace_id="ws-1", wait=False)
    clock = iter([0, elapsed, elapsed])
    monkeypatch.setattr(module, "time", SimpleNamespace(monotonic=lambda: next(clock)))
    stream = Mock(side_effect=FakeRPCError("UNAVAILABLE"))
    poll = Mock()
    monkeypatch.setattr(sandbox, "_wait_ready_stream", stream)
    monkeypatch.setattr(sandbox, "_wait_ready_poll", poll)
    if elapsed < 1:
        sandbox.wait_ready(timeout=1)
        poll.assert_called_once_with(0.25)
    else:
        with pytest.raises(Exception):
            sandbox.wait_ready(timeout=1)
        poll.assert_not_called()


@pytest.mark.parametrize("code", ["NOT_FOUND", "UNAVAILABLE", "DEADLINE_EXCEEDED", "PERMISSION_DENIED", "UNAUTHENTICATED", "CANCELLED", "RESOURCE_EXHAUSTED"])
def test_wait_ready_poll_tolerates_transient_errors(code):
    rpc = FakeRPC()
    rpc.wait_unimplemented = True
    original_get = rpc.get_session
    calls = 0

    def get_session(req):
        nonlocal calls
        calls += 1
        if calls == 1:
            raise FakeRPCError(code)
        return original_get(req)

    rpc.get_session = get_session
    sandbox = Client(rpc=rpc).create(workspace_id="ws-1", wait=False)
    if code in {"NOT_FOUND", "UNAVAILABLE", "DEADLINE_EXCEEDED"}:
        sandbox.wait_ready(timeout=2)
        assert sandbox.state == "RUNNING"
        assert calls == 2
    else:
        with pytest.raises(Exception):
            sandbox.wait_ready(timeout=2)
        assert calls == 1


@pytest.mark.parametrize("states", [[], [pb.SESSION_STATE_CREATING]])
def test_wait_ready_recovers_clean_stream_close(states):
    rpc = FakeRPC()
    rpc.wait_states = states
    sandbox = Client(rpc=rpc).create(workspace_id="ws-1", wait=False)
    sandbox.wait_ready(timeout=1)
    assert sandbox.state == "RUNNING"
    assert len(rpc.requests["get_session"]) == 1


@pytest.mark.parametrize("code", ["INTERNAL", "ABORTED", "UNKNOWN", "PERMISSION_DENIED", "CANCELLED"])
@pytest.mark.parametrize("cause", [FakeRPCError("DEADLINE_EXCEEDED"), TimeoutError("upstream deadline"), RuntimeError("GOAWAY"), RuntimeError("application timeout")])
def test_wait_ready_classifies_wrapped_transport_errors(code, cause):
    rpc = FakeRPC()
    def fail(req, **kwargs):
        raise FakeRPCError(code) from cause
    rpc.wait_session = fail
    sandbox = Client(rpc=rpc).create(workspace_id="ws-1", wait=False)
    # GOAWAY is a connection failure under any code; the rest needs a transport-ambiguous code.
    recover = str(cause) == "GOAWAY" or (
        code in {"INTERNAL", "ABORTED", "UNKNOWN", "CANCELLED"} and str(cause) != "application timeout"
    )
    if recover:
        sandbox.wait_ready(timeout=1)
        assert sandbox.state == "RUNNING"
        assert len(rpc.requests["get_session"]) == 1
    else:
        with pytest.raises(Exception):
            sandbox.wait_ready(timeout=1)
        assert not rpc.requests.get("get_session")


@pytest.mark.parametrize("states", [[], [pb.SESSION_STATE_CREATING]])
def test_wait_ready_clean_close_after_budget_raises_timeout(monkeypatch, states):
    from types import SimpleNamespace
    import tenki_sandbox.sandbox as module

    rpc = FakeRPC()
    rpc.wait_states = states
    sandbox = Client(rpc=rpc).create(workspace_id="ws-1", wait=False)
    clock = iter([0, 1.25])
    monkeypatch.setattr(module, "time", SimpleNamespace(monotonic=lambda: next(clock)))
    with pytest.raises(TimeoutError):
        sandbox.wait_ready(timeout=1)
    assert not rpc.requests.get("get_session")


def _chained(outer, cause):
    outer.__cause__ = cause
    return outer


def _rpc_error(code, message):
    error = FakeRPCError(code)
    error.args = (message,)
    return error


@pytest.mark.parametrize("make_error,recover", [
    (lambda: _chained(SandboxError("injected unavailable"), FakeRPCError("UNAVAILABLE")), True),
    (lambda: _chained(SnapshotNotFoundError("snapshot not found"), FakeRPCError("NOT_FOUND")), True),
    (lambda: _rpc_error("INTERNAL", "Received RST_STREAM with error code 2"), True),
    (lambda: _chained(PermissionDeniedError("denied"), FakeRPCError("PERMISSION_DENIED")), False),
])
def test_wait_ready_poll_classifies_mapped_errors(make_error, recover):
    rpc = FakeRPC()
    rpc.wait_unimplemented = True
    original_get = rpc.get_session
    calls = 0

    def get_session(req):
        nonlocal calls
        calls += 1
        if calls == 1:
            raise make_error()
        return original_get(req)

    rpc.get_session = get_session
    sandbox = Client(rpc=rpc).create(workspace_id="ws-1", wait=False)
    if recover:
        sandbox.wait_ready(timeout=2)
        assert sandbox.state == "RUNNING"
        assert calls == 2
    else:
        with pytest.raises(PermissionDeniedError):
            sandbox.wait_ready(timeout=2)
        assert calls == 1


def test_wait_ready_poll_bounds_rpc_by_remaining_budget():
    rpc = FakeRPC()
    rpc.wait_unimplemented = True
    rpc._accepts_call_timeout = True
    original_get = rpc.get_session
    timeouts = []

    def get_session(req, **kwargs):
        timeouts.append(kwargs.get("timeout"))
        return original_get(req)

    rpc.get_session = get_session
    sandbox = Client(rpc=rpc).create(workspace_id="ws-1", wait=False)
    sandbox.wait_ready(timeout=1)
    assert timeouts and 0 < timeouts[0] <= 1


def test_wait_ready_timeout_reports_last_poll_error():
    rpc = FakeRPC()
    rpc.wait_unimplemented = True

    def get_session(req):
        raise _rpc_error("UNAVAILABLE", "edge unreachable")

    rpc.get_session = get_session
    sandbox = Client(rpc=rpc).create(workspace_id="ws-1", wait=False)
    with pytest.raises(TimeoutError, match="edge unreachable"):
        sandbox.wait_ready(timeout=0.3)


@pytest.mark.parametrize("budget,unary_timeout,cap", [(60, None, 10), (60, 2, 2), (1, None, 1)])
def test_wait_ready_poll_caps_each_attempt(budget, unary_timeout, cap):
    rpc = FakeRPC()
    rpc.wait_unimplemented = True
    rpc._accepts_call_timeout = True
    rpc._timeout = unary_timeout
    original_get = rpc.get_session
    timeouts = []

    def get_session(req, **kwargs):
        timeouts.append(kwargs.get("timeout"))
        return original_get(req)

    rpc.get_session = get_session
    sandbox = Client(rpc=rpc).create(workspace_id="ws-1", wait=False)
    sandbox.wait_ready(timeout=budget)
    assert timeouts and 0 < timeouts[0] <= cap


def test_wait_classifier_retries_io_timeout_but_not_terminal_errors():
    from tenki_sandbox.sandbox import _is_retryable_wait_poll_error, _is_retryable_wait_stream_error

    io_timeout = _rpc_error("UNKNOWN", "read tcp 10.0.0.1:443: i/o timeout")
    assert _is_retryable_wait_stream_error(io_timeout)
    assert _is_retryable_wait_poll_error(io_timeout)
    terminal = RuntimeError("sandbox entered terminal state: TERMINATED: connection reset by peer")
    assert not _is_retryable_wait_stream_error(terminal)
    assert not _is_retryable_wait_poll_error(terminal)


def test_wait_ready_poll_keeps_injected_rpc_contract():
    class StrictRPC(FakeRPC):
        def get_session(self, req):
            return super().get_session(req)

    rpc = StrictRPC()
    rpc.wait_unimplemented = True
    sandbox = Client(rpc=rpc).create(workspace_id="ws-1", wait=False)
    sandbox.wait_ready(timeout=1)
    assert sandbox.state == "RUNNING"


def test_client_enables_http2_keepalive(monkeypatch):
    import grpc

    channel_options = []

    def new_channel(_target, options=None):
        from unittest.mock import MagicMock

        channel_options.append(dict(options or ()))
        return MagicMock()

    monkeypatch.setattr(grpc, "insecure_channel", new_channel)
    Client(base_url="http://localhost:8090", auth_token="tk_test")
    assert channel_options[0] == {
        "grpc.keepalive_time_ms": 30_000,
        "grpc.keepalive_timeout_ms": 5_000,
        "grpc.http2.ping_timeout_ms": 5_000,
        "grpc.http2.max_pings_without_data": 0,
        "grpc.primary_user_agent": f"luxor-sandbox-python/{SDK_VERSION}",
        "grpc.max_receive_message_length": 33 << 20,
    }

def test_create_cleans_up_when_old_server_drops_public_egress():
    rpc = FakeRPC()
    rpc.create_session_with_public_egress = lambda req: pb.CreateSessionWithPublicEgressResponse(response=rpc.create_session(req.request))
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


@pytest.mark.parametrize("code", ["UNAVAILABLE", "NOT_FOUND"])
def test_wait_resumed_tolerates_transient_poll_failure(monkeypatch, code):
    rpc = FakeRPC()
    rpc.get_states = [pb.SESSION_STATE_RESUMING, pb.SESSION_STATE_RUNNING]
    sandbox = Client(rpc=rpc).create(workspace_id="ws-1", wait=False)
    calls = _flaky_get_session(rpc, _rpc_error(code, "transient"))
    monkeypatch.setattr("tenki_sandbox.sandbox.time.sleep", lambda _duration: None)

    sandbox.wait_resumed(timeout=5)

    assert sandbox.state == "RUNNING"
    assert len(calls) == 3


def test_resume_does_not_retry_ssh_unavailable(monkeypatch):
    from tenki_sandbox.errors import SSHUnavailableError

    rpc = FakeRPC()
    sandbox = Client(rpc=rpc).create(workspace_id="ws-1", wait=False)
    _script_resume(rpc, [_rpc_error("UNAVAILABLE", "ssh gateway unavailable")])
    sleeps = _fake_resume_clock(monkeypatch)
    with pytest.raises(SSHUnavailableError):
        sandbox.resume()
    assert len(rpc.requests["resume_session"]) == 1
    assert sleeps == []
