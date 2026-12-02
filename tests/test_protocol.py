import pytest

from pykv.protocol import OK, Error, ProtocolError, SimpleString, encode_reply, parse_command


def test_parse_simple_command():
    assert parse_command("set name ada") == ["SET", "name", "ada"]


def test_parse_only_uppercases_the_command_name():
    assert parse_command("get MixedCase") == ["GET", "MixedCase"]


def test_parse_quoted_values():
    assert parse_command('SET greeting "hello world"') == ["SET", "greeting", "hello world"]


def test_parse_strips_whitespace_and_crlf():
    assert parse_command("  PING  \r\n") == ["PING"]


def test_parse_empty_line():
    assert parse_command("   ") == []


def test_parse_unbalanced_quotes():
    with pytest.raises(ProtocolError):
        parse_command('SET k "oops')


@pytest.mark.parametrize(
    "reply, expected",
    [
        (OK, "+OK\n"),
        (SimpleString("PONG"), "+PONG\n"),
        (Error("bad"), "-ERR bad\n"),
        (None, "_\n"),
        (42, ":42\n"),
        (True, ":1\n"),
        ("hello world", "$hello world\n"),
        (["a", 1, None], "*3\n$a\n:1\n_\n"),
        ([], "*0\n"),
    ],
)
def test_encode_reply(reply, expected):
    assert encode_reply(reply) == expected


def test_encode_unknown_type():
    with pytest.raises(TypeError):
        encode_reply(3.14)
