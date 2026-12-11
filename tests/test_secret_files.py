import pytest
from _parity import PARITY_VECTORS
from hypothesis import given
from hypothesis import strategies as st

from tenki_sandbox._internal.proto.tenki.sandbox.v1 import secret_file_pb2 as pb
from tenki_sandbox.secret_files import secret_file_names, valid_secret_files

ROOTS = ["/home/tenki/", "/home/sandbox/", "/workspace/", "/app/"]
TAIL = st.lists(st.from_regex(r"[A-Za-z0-9_-][A-Za-z0-9._-]{0,11}", fullmatch=True), min_size=1, max_size=4).map("/".join)
SAFE_PATH = st.builds(lambda root, tail: root + tail, st.sampled_from(ROOTS), TAIL)
NAME = st.from_regex(r"[A-Za-z_][A-Za-z0-9_-]{0,15}", fullmatch=True)
SEPARATOR = st.sampled_from([" ", ",", "=", ";", "\n", "\t", "\r\n"])
SUFFIX = st.sampled_from(["", ".json", " ", "\n"])


def raw_file(path):
    return pb.RuntimeSecretFile(path=path, raw=pb.RuntimeSecretReference(name="TOKEN"))


@st.composite
def marked_content(draw, marker, max_size):
    names = draw(st.lists(NAME, max_size=max_size))
    text = "".join(draw(SEPARATOR) + marker + name for name in names)
    return names, text + (draw(SUFFIX) if names else "")


@pytest.mark.parametrize(
    "path, valid", [pytest.param(v["path"], v["valid"], id=v["name"]) for v in PARITY_VECTORS["secret_file_paths"]]
)
def test_valid_secret_files(path, valid):
    assert valid_secret_files([raw_file(path)], 0) is valid


@given(SAFE_PATH)
def test_valid_secret_files_accepts_a_root_and_safe_segments(path):
    assert valid_secret_files([raw_file(path)], 0)


@given(SAFE_PATH, st.data(), st.integers(min_value=0, max_value=0x1F))
def test_valid_secret_files_rejects_any_control_character(path, data, code):
    at = data.draw(st.integers(min_value=0, max_value=len(path)))
    assert not valid_secret_files([raw_file(path[:at] + chr(code) + path[at:])], 0)


@given(TAIL)
def test_valid_secret_files_rejects_both_guest_homes_naming_the_same_file(tail):
    assert not valid_secret_files([raw_file("/home/tenki/" + tail), raw_file("/home/sandbox/" + tail)], 0)


@pytest.mark.parametrize(
    "content, names",
    [pytest.param(v["content"], v["names"], id=v["name"]) for v in PARITY_VECTORS["secret_file_names"]],
)
def test_secret_file_names(content, names):
    assert secret_file_names(content) == names


@given(marked_content("secrets://", 10))
def test_secret_file_names_finds_each_name_once_in_first_seen_order(case):
    names, text = case
    assert secret_file_names(text) == list(dict.fromkeys(names))


@given(marked_content("\\secrets://", 10))
def test_secret_file_names_skips_escaped_markers(case):
    _, text = case
    assert secret_file_names(text) == []


@given(st.lists(NAME, max_size=80, unique=True))
def test_secret_file_names_rejects_more_than_64_names(names):
    found = secret_file_names("".join(" secrets://" + name for name in names))
    assert (found is not None) == (len(names) <= 64)


@given(marked_content("secrets://", 5), st.data(), st.sampled_from([0, 1, 8, 0x0B, 0x0C, 0x0E, 0x1B, 0x1F]))
def test_secret_file_names_rejects_forbidden_control_characters(case, data, code):
    _, text = case
    at = data.draw(st.integers(min_value=0, max_value=len(text)))
    assert secret_file_names(text[:at] + chr(code) + text[at:]) is None
