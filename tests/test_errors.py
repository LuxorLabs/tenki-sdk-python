from __future__ import annotations

import pytest
from google.protobuf import any_pb2
from hypothesis import given
from hypothesis import strategies as st

from tenki_sandbox import BaseImageUnavailableError, InvalidStateError
from tenki_sandbox.errors import (
    _error_info_reason,
    _first_string_field,
    _grpc_status_message_class,
    map_rpc_error,
)


def _field(number: int, value: str) -> bytes:
    data = value.encode()
    return bytes([number << 3 | 2, len(data)]) + data


class _DetailedError(Exception):
    def __init__(self, code_name: str, message: str, *details: any_pb2.Any):
        super().__init__(message)
        self._code_name = code_name
        self._message = message
        status = _grpc_status_message_class()()
        status.details.extend(details)
        self._status = status.SerializeToString()

    def code(self):
        return type("Code", (), {"name": self._code_name})()

    def details(self):
        return self._message

    def trailing_metadata(self):
        return (("grpc-status-details-bin", self._status),)


def _detail(type_name: str, value: bytes) -> any_pb2.Any:
    return any_pb2.Any(type_url=f"type.googleapis.com/{type_name}", value=value)


@pytest.mark.parametrize(
    ("data", "want"),
    [
        pytest.param(b"", None, id="When_the_message_is_empty_then_should_return_none"),
        pytest.param(_field(2, "tenki.cloud"), None, id="When_field_1_is_absent_then_should_return_none"),
        pytest.param(b"\x08\x01" + _field(1, "R"), "R", id="When_a_varint_comes_first_then_should_skip_it"),
        pytest.param(b"\x09" + b"\x00" * 8 + _field(1, "R"), "R", id="When_a_fixed64_comes_first_then_should_skip_it"),
        pytest.param(b"\x0d" + b"\x00" * 4 + _field(1, "R"), "R", id="When_a_fixed32_comes_first_then_should_skip_it"),
        pytest.param(_field(2, "d") + _field(1, "R"), "R", id="When_field_1_follows_another_then_should_return_it"),
        pytest.param(b"\x0a\x05A", None, id="When_the_length_overruns_then_should_return_none"),
        pytest.param(b"\x0b", None, id="When_the_wire_type_is_unsupported_then_should_return_none"),
        pytest.param(b"\x80", None, id="When_the_varint_is_truncated_then_should_return_none"),
        pytest.param(b"\x0a\x01\xff", None, id="When_the_text_is_not_utf8_then_should_return_none"),
    ],
)
def test_first_string_field(data: bytes, want: str | None):
    assert _first_string_field(data) == want


@pytest.mark.parametrize(
    ("err", "want"),
    [
        pytest.param(Exception("plain"), "", id="When_the_error_has_no_status_then_should_return_no_reason"),
        pytest.param(
            _DetailedError("FAILED_PRECONDITION", "refused", _detail("google.rpc.RetryInfo", _field(1, "X"))),
            "",
            id="When_the_detail_is_another_type_then_should_return_no_reason",
        ),
        pytest.param(
            _DetailedError("FAILED_PRECONDITION", "refused", _detail("google.rpc.ErrorInfo", b"\x0a\x05A")),
            "",
            id="When_the_detail_is_malformed_then_should_return_no_reason",
        ),
        pytest.param(
            _DetailedError("FAILED_PRECONDITION", "refused", _detail("google.rpc.ErrorInfo", _field(1, "BASE_IMAGE_UNAVAILABLE"))),
            "BASE_IMAGE_UNAVAILABLE",
            id="When_the_detail_carries_a_reason_then_should_return_it",
        ),
    ],
)
def test_error_info_reason(err: Exception, want: str):
    assert _error_info_reason(err) == want

def test_map_rpc_error_base_image_unavailable_reason():
    err = _DetailedError(
        "FAILED_PRECONDITION",
        "base v2 is not offered here",
        _detail("google.rpc.ErrorInfo", _field(1, "BASE_IMAGE_UNAVAILABLE")),
    )

    mapped = map_rpc_error(err)

    assert (type(mapped), isinstance(mapped, InvalidStateError), str(mapped)) == (
        BaseImageUnavailableError,
        True,
        "base v2 is not offered here",
    )


@given(reason=st.from_regex(r"[A-Z_]{0,40}", fullmatch=True), domain=st.text(max_size=40))
def test_first_string_field_properties(reason: str, domain: str):
    assert _first_string_field(_varint_field(2, domain) + _varint_field(1, reason)) == reason


@given(data=st.binary(max_size=64))
def test_first_string_field_never_raises(data: bytes):
    got = _first_string_field(data)
    assert got is None or isinstance(got, str)


def _varint_field(number: int, value: str) -> bytes:
    data = value.encode()
    length, encoded = len(data), b""
    while True:
        byte = length & 0x7F
        length >>= 7
        encoded += bytes([byte | 0x80 if length else byte])
        if not length:
            break
    return bytes([number << 3 | 2]) + encoded + data
