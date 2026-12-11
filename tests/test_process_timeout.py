from __future__ import annotations

import threading
from datetime import timedelta
from decimal import Decimal

import pytest
from hypothesis import given
from hypothesis import strategies as st

from tenki_sandbox._pb import pb
from tenki_sandbox._time import run_timeout_ms
from tenki_sandbox.aio.process import AsyncProcess
from tenki_sandbox.errors import InvalidArgumentError
from tenki_sandbox.process import Process

from _parity import PARITY_VECTORS

SESSION_ID = "11111111-1111-1111-1111-111111111111"

class ExitFrameRPC:
    """Replays optional output and one exit frame, recording the start request."""

    def __init__(
        self,
        *,
        exit_code=0,
        signal="",
        timed_out=False,
        reason="exit",
        stdout=b"",
        stderr=b"",
    ):
        self.exit = dict(
            exit_code=exit_code, signal=signal, timed_out=timed_out, reason=reason
        )
        self.stdout = stdout
        self.stderr = stderr
        self.run_starts = []

    def run(self, requests):
        first = next(requests)
        self.run_starts.append(first.start)
        yield pb.RunResponse(started=pb.RunStarted(pid=42))
        if self.stdout:
            yield pb.RunResponse(stdout=self.stdout)
        if self.stderr:
            yield pb.RunResponse(stderr=self.stderr)
        yield pb.RunResponse(exit=pb.RunExit(duration_ms=10, **self.exit))


def _result(**kwargs):
    proc = Process(ExitFrameRPC(**kwargs), SESSION_ID, ["cmd"])
    return proc.wait(timeout=5)


def _timeout_inputs(ns):
    if ns is None:
        return [None]
    if ns % 1000:
        return [ns / 1_000_000_000]
    return [ns / 1_000_000_000, timedelta(microseconds=ns // 1000)]


@pytest.mark.parametrize(
    "timeout, want",
    [
        pytest.param(timeout, vector["want"], id=f"{vector['name']}-{type(timeout).__name__}")
        for vector in PARITY_VECTORS["run_timeout_ms"]
        for timeout in _timeout_inputs(vector["timeout_ns"])
    ],
)
def test_run_timeout_ms_on_the_start_frame(timeout, want):
    rpc = ExitFrameRPC()
    Process(rpc, SESSION_ID, ["cmd"], timeout=timeout).wait(timeout=5)

    assert rpc.run_starts[0].timeout_ms == want


@given(st.floats(allow_nan=False), st.floats(allow_nan=False))
def test_run_timeout_ms_properties(x, y):
    a, b = sorted((x, y))
    got_a, got_b = run_timeout_ms(a), run_timeout_ms(b)

    assert 0 <= got_a <= 0xFFFF_FFFF
    assert (got_a == 0) == (a <= 0)
    assert got_a <= got_b


@given(st.integers(min_value=1, max_value=10**6 - 1), st.integers(min_value=1, max_value=9), st.data())
def test_run_timeout_ms_floors_fractional_milliseconds(whole_ms, places, data):
    fraction = 10**places - 1 - data.draw(st.integers(min_value=0, max_value=10**places - 1))

    got = run_timeout_ms(float(f"{whole_ms * 10**places + fraction}e-{places + 3}"))

    assert got == whole_ms


@given(st.integers(min_value=-(10**13), max_value=10**13))
def test_run_timeout_ms_agrees_for_seconds_and_timedelta(us):
    assert run_timeout_ms(us / 1_000_000) == run_timeout_ms(timedelta(microseconds=us))


@pytest.mark.parametrize("timeout", [float("nan"), Decimal("NaN")], ids=["float-nan", "decimal-nan"])
def test_run_timeout_ms_rejects_nan(timeout):
    with pytest.raises(InvalidArgumentError, match="timeout must not be NaN"):
        run_timeout_ms(timeout)


def test_sync_process_rejects_nan_timeout_before_starting():
    rpc = ExitFrameRPC()
    with pytest.raises(InvalidArgumentError, match="timeout must not be NaN"):
        Process(rpc, SESSION_ID, ["cmd"], timeout=float("nan"))

    assert rpc.run_starts == []


async def test_async_process_rejects_nan_timeout_before_starting():
    rpc = ExitFrameRPC()
    with pytest.raises(InvalidArgumentError, match="timeout must not be NaN"):
        await AsyncProcess.start(rpc, SESSION_ID, ["cmd"], timeout=float("nan"))

    assert rpc.run_starts == []


def test_timed_out_frame_is_not_ok_even_with_exit_code_zero():
    # A timed-out run can arrive as exit 0.
    result = _result(exit_code=0, timed_out=True, reason="timeout")

    assert result.timed_out is True
    assert result.exit_code == 0
    assert result.reason == "timeout"
    assert result.ok is False


def test_grace_timeout_stays_distinguishable():
    result = _result(exit_code=-1, timed_out=True, reason="grace_timeout")

    assert result.timed_out is True
    assert result.reason == "grace_timeout"
    assert result.ok is False


def test_timed_out_result_keeps_the_output_captured_so_far():
    result = _result(
        exit_code=0,
        timed_out=True,
        reason="timeout",
        stdout=b"listening on :3000\n",
        stderr=b"warn: slow start\n",
    )

    assert result.stdout == b"listening on :3000\n"
    assert result.stderr == b"warn: slow start\n"


def test_timed_out_result_fails_check():
    result = _result(exit_code=0, timed_out=True, reason="timeout")

    with pytest.raises(Exception):
        result.check()


def test_clean_exit_is_still_ok():
    result = _result(exit_code=0, reason="exit")

    assert result.timed_out is False
    assert result.ok is True


def test_non_zero_exit_is_not_ok():
    result = _result(exit_code=3, reason="exit")

    assert result.ok is False


class StalledRunRPC:
    """A guest that starts the process and then goes quiet.

    An older guest-agent that ignores timeout_ms behaves this way when a
    backgrounded grandchild holds the run's stdout/stderr open. The SDK does not
    compensate, so exec() blocks - `Process.wait(timeout=...)` is the caller's own
    escape hatch, not the command's budget.
    """

    def __init__(self):
        self.signals = []
        self.release = threading.Event()

    def run(self, requests):
        next(requests)
        yield pb.RunResponse(started=pb.RunStarted(pid=42))
        for req in requests:
            if req.HasField("signal"):
                self.signals.append(req.signal.signal)
        self.release.wait(timeout=5)


def test_wait_timeout_is_a_local_bound_not_the_command_budget():
    rpc = StalledRunRPC()
    proc = Process(rpc, SESSION_ID, ["start-server"], timeout=60)
    try:
        with pytest.raises(TimeoutError):
            proc.wait(timeout=0.2)
    finally:
        rpc.release.set()
