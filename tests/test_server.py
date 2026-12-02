"""End-to-end tests: a real server on a random port, talked to over TCP."""

import asyncio
import socket
import threading
import time

import pytest

from pykv.client import PyKVClient, ResponseError
from pykv.commands import CommandHandler
from pykv.server import PyKVServer
from pykv.store import KVStore


@pytest.fixture
def server(clock):
    store = KVStore(max_keys=100, clock=clock)
    server = PyKVServer(
        CommandHandler(store), store, host="127.0.0.1", port=0, sweep_interval=0.05, max_line_bytes=1024
    )
    server.store = store  # handy for assertions

    loop = asyncio.new_event_loop()
    started = threading.Event()

    def run():
        asyncio.set_event_loop(loop)
        loop.run_until_complete(server.start())
        started.set()
        loop.run_forever()

    thread = threading.Thread(target=run, daemon=True)
    thread.start()
    assert started.wait(timeout=5)

    yield server

    asyncio.run_coroutine_threadsafe(server.stop(), loop).result(timeout=5)
    loop.call_soon_threadsafe(loop.stop)
    thread.join(timeout=5)
    loop.close()


@pytest.fixture
def client(server):
    with PyKVClient("127.0.0.1", server.port) as c:
        yield c


def test_ping(client):
    assert client.ping() == "PONG"


def test_set_get_delete(client):
    assert client.set("name", "ada") == "OK"
    assert client.get("name") == "ada"
    assert client.delete("name") == 1
    assert client.get("name") is None


def test_values_with_spaces_and_quotes(client):
    value = 'she said "hi" and left \\o/'
    client.set("quote", value)
    assert client.get("quote") == value


def test_error_reply_raises(client):
    with pytest.raises(ResponseError, match="unknown command"):
        client.execute("NOPE")


def test_list_reply(client):
    client.set("user:1", "a")
    client.set("user:2", "b")
    assert sorted(client.keys("user:*")) == ["user:1", "user:2"]


def test_clients_share_the_same_data(server, client):
    client.set("shared", "yes")
    with PyKVClient("127.0.0.1", server.port) as other:
        assert other.get("shared") == "yes"


def test_quit_closes_connection(server):
    with socket.create_connection(("127.0.0.1", server.port), timeout=5) as sock:
        sock.sendall(b"QUIT\n")
        assert sock.recv(1024) == b"+OK\n"
        assert sock.recv(1024) == b""  # server closed the connection


def test_line_too_long(server):
    with socket.create_connection(("127.0.0.1", server.port), timeout=5) as sock:
        sock.sendall(b"SET k " + b"x" * 4096 + b"\n")
        assert sock.recv(1024).startswith(b"-ERR line too long")


def test_raw_protocol_with_crlf(server):
    # telnet sends \r\n, make sure that works too
    with socket.create_connection(("127.0.0.1", server.port), timeout=5) as sock:
        sock.sendall(b"SET a 1\r\nGET a\r\n")
        data = b""
        while data.count(b"\n") < 2:
            data += sock.recv(1024)
        assert data == b"+OK\n$1\n"


def test_background_sweep_removes_expired_keys(server, client, clock):
    client.set("temp", "x", ttl=5)
    client.set("keep", "y")
    clock.advance(10)

    deadline = time.time() + 2
    while len(server.store) > 1 and time.time() < deadline:
        time.sleep(0.02)
    assert len(server.store) == 1
