import pytest

from pykv.commands import CommandHandler
from pykv.protocol import OK, Error, SimpleString


@pytest.fixture
def handler(store):
    return CommandHandler(store)


def run(handler, line):
    return handler.execute(line.split())


def test_ping(handler):
    assert run(handler, "PING") == SimpleString("PONG")
    assert run(handler, "PING hi") == "hi"


def test_set_and_get(handler):
    assert run(handler, "SET a 1") == OK
    assert run(handler, "GET a") == "1"
    assert run(handler, "GET b") is None


def test_command_names_are_case_insensitive(handler):
    assert run(handler, "set a 1") == OK


def test_set_with_expiry(handler, clock):
    run(handler, "SET a 1 EX 10")
    assert run(handler, "TTL a") == 10
    clock.advance(10)
    assert run(handler, "GET a") is None


@pytest.mark.parametrize("line", ["SET a 1 EX", "SET a 1 PX 10", "SET a 1 EX abc", "SET a 1 EX -5"])
def test_set_with_bad_expiry(handler, line):
    assert isinstance(run(handler, line), Error)


def test_unknown_command(handler):
    assert run(handler, "HELLO") == Error("unknown command 'HELLO'")


def test_wrong_number_of_arguments(handler):
    assert run(handler, "GET") == Error("wrong number of arguments for 'GET'")
    assert run(handler, "GET a b") == Error("wrong number of arguments for 'GET'")


def test_empty_command(handler):
    assert isinstance(handler.execute([]), Error)


def test_del_and_exists(handler):
    run(handler, "SET a 1")
    run(handler, "SET b 2")
    assert run(handler, "EXISTS a") == 1
    assert run(handler, "DEL a b c") == 2
    assert run(handler, "EXISTS a") == 0


def test_expire(handler):
    assert run(handler, "EXPIRE nope 10") == 0
    run(handler, "SET a 1")
    assert run(handler, "EXPIRE a 10") == 1
    assert run(handler, "TTL a") == 10


def test_incr(handler):
    assert run(handler, "INCR visits") == 1
    assert run(handler, "INCR visits") == 2
    run(handler, "SET name ada")
    assert run(handler, "INCR name") == Error("value is not an integer")


def test_keys_dbsize_flushdb(handler):
    run(handler, "SET user:1 a")
    run(handler, "SET user:2 b")
    run(handler, "SET order:1 c")
    assert sorted(run(handler, "KEYS user:*")) == ["user:1", "user:2"]
    assert run(handler, "DBSIZE") == 3
    assert run(handler, "FLUSHDB") == OK
    assert run(handler, "DBSIZE") == 0


def test_info(handler):
    run(handler, "SET a 1")
    run(handler, "GET a")
    info = run(handler, "INFO")
    assert "keys:1" in info
    assert "hits:1" in info
    assert "persistence:off" in info


def test_compact_without_persistence(handler):
    assert run(handler, "COMPACT") == Error("persistence is disabled")
