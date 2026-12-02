import json

import pytest

from pykv.commands import CommandHandler
from pykv.persistence import AppendOnlyLog, CorruptLogError
from pykv.store import KVStore


@pytest.fixture
def log_path(tmp_path):
    return tmp_path / "test.aof"


def make_handler(log_path, clock, **log_kwargs):
    store = KVStore(max_keys=100, clock=clock)
    aof = AppendOnlyLog(log_path, **log_kwargs)
    aof.replay(store)
    aof.open()
    return store, aof, CommandHandler(store, aof)


def restart(log_path, clock):
    """Simulate a server restart: a brand new store rebuilt from the log."""
    store = KVStore(max_keys=100, clock=clock)
    AppendOnlyLog(log_path).replay(store)
    return store


def test_replay_missing_file_is_fine(log_path, store):
    assert AppendOnlyLog(log_path).replay(store) == 0


def test_data_survives_restart(log_path, clock):
    _, aof, handler = make_handler(log_path, clock)
    for line in ["SET a 1", "SET b 2", "INCR counter", "INCR counter", "DEL b"]:
        handler.execute(line.split())
    aof.close()

    store = restart(log_path, clock)
    assert store.get("a") == "1"
    assert store.get("b") is None
    assert store.get("counter") == "2"


def test_ttl_survives_restart(log_path, clock):
    _, aof, handler = make_handler(log_path, clock)
    handler.execute("SET session abc EX 100".split())
    handler.execute("SET other x".split())
    handler.execute("EXPIRE other 50".split())
    aof.close()

    clock.advance(60)  # "server was down for a minute"
    store = restart(log_path, clock)
    assert store.ttl("session") == 40
    assert store.get("other") is None


def test_flush_is_replayed(log_path, clock):
    _, aof, handler = make_handler(log_path, clock)
    handler.execute("SET a 1".split())
    handler.execute(["FLUSHDB"])
    handler.execute("SET b 2".split())
    aof.close()

    assert restart(log_path, clock).keys() == ["b"]


def test_reads_are_not_logged(log_path, clock):
    _, aof, handler = make_handler(log_path, clock)
    handler.execute("SET a 1".split())
    handler.execute("GET a".split())
    handler.execute("DEL missing".split())
    aof.close()

    assert len(log_path.read_text().splitlines()) == 1


def test_incomplete_last_line_is_ignored(log_path, clock):
    record = {"op": "set", "key": "a", "value": "1", "expires_at": None}
    log_path.write_text(json.dumps(record) + "\n" + '{"op": "set", "ke')

    store = restart(log_path, clock)
    assert store.get("a") == "1"


def test_corrupt_line_in_the_middle_raises(log_path, clock):
    record = json.dumps({"op": "set", "key": "a", "value": "1", "expires_at": None})
    log_path.write_text(record + "\nnot json\n" + record + "\n")

    with pytest.raises(CorruptLogError, match=":2:"):
        restart(log_path, clock)


def test_unknown_op_raises(log_path, clock):
    log_path.write_text('{"op": "explode"}\n')
    with pytest.raises(CorruptLogError, match="unknown op"):
        restart(log_path, clock)


def test_missing_field_raises(log_path, clock):
    log_path.write_text('{"op": "set", "key": "a"}\n')
    with pytest.raises(CorruptLogError, match="missing field"):
        restart(log_path, clock)


def test_compact_shrinks_the_log(log_path, clock):
    store, aof, handler = make_handler(log_path, clock)
    for i in range(50):
        handler.execute(["SET", "counter", str(i)])
    assert len(log_path.read_text().splitlines()) == 50

    handler.execute(["COMPACT"])
    assert len(log_path.read_text().splitlines()) == 1

    # The log still works after compacting.
    handler.execute("SET other 1".split())
    aof.close()
    restored = restart(log_path, clock)
    assert restored.get("counter") == "49"
    assert restored.get("other") == "1"


def test_auto_compaction(log_path, clock):
    store, aof, handler = make_handler(log_path, clock, rewrite_min_records=20, rewrite_growth_factor=2)
    for i in range(25):
        handler.execute(["SET", "same-key", str(i)])
    aof.close()

    # Without compaction there would be 25 lines.
    assert len(log_path.read_text().splitlines()) < 25
    assert restart(log_path, clock).get("same-key") == "24"


def test_append_before_open_raises(log_path):
    with pytest.raises(RuntimeError):
        AppendOnlyLog(log_path).append({"op": "flush"})


def test_fsync_mode(log_path, clock):
    _, aof, handler = make_handler(log_path, clock, fsync=True)
    handler.execute("SET a 1".split())
    aof.close()
    assert restart(log_path, clock).get("a") == "1"
