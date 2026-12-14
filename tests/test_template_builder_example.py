from __future__ import annotations

import importlib.util
import os
from pathlib import Path

import pytest
from _fakes import FakeClient

os.environ.setdefault("TENKI_WORKSPACE_ID", "01900000-0000-7000-8000-000000000001")

_EXAMPLE_PATH = Path(__file__).parents[1] / "examples" / "template_builder.py"
_SPEC = importlib.util.spec_from_file_location("template_builder_example", _EXAMPLE_PATH)
assert _SPEC is not None and _SPEC.loader is not None
example = importlib.util.module_from_spec(_SPEC)
_SPEC.loader.exec_module(example)


def test_filesystem_example_declares_boot_runtime_and_uses_variadic_exec():
    client = FakeClient()

    example.filesystem_workflow(client)

    runtime = client.templates.spec.to_dict()["runtime"]
    assert runtime["runAt"] == "boot"
    assert "snapshotMode" not in runtime
    assert client.create_kwargs["wait_for_runtime"] is True
    assert client.sandbox.exec_args == ("cat", "/home/tenki/app/.template-built")
    assert client.sandbox.closed is True


@pytest.mark.parametrize(
    "metadata",
    [
        {"restore_mode": "memory", "restore_degraded": "false"},
        {
            "restore_mode": "cold_boot",
            "restore_degraded": "true",
            "restore_reason": "incompatible_cpu",
        },
    ],
)
def test_memory_example_accepts_memory_restore_and_attributed_cold_fallback(metadata):
    client = FakeClient(metadata)

    example.memory_workflow(client)

    runtime = client.templates.spec.to_dict()["runtime"]
    assert runtime["runAt"] == "build"
    assert runtime["snapshotMode"] == "memory"
    assert client.sandbox.closed is True


def test_memory_example_rejects_missing_restore_attribution():
    client = FakeClient({})

    with pytest.raises(RuntimeError, match="unexpected restore mode"):
        example.memory_workflow(client)

    assert client.sandbox.closed is True
