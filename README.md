# pykv

A small Redis-like key-value store written in Python, with no third-party dependencies.

I built pykv to learn how a storage server like Redis works under the hood: what happens when a key expires, how memory limits are enforced, and how data survives a restart. Building a smaller version myself was the best way I found to answer those questions.

It is not meant to replace Redis. It is a learning project with a clear design, real tests and honest trade-offs.

## Features

- **TCP server** built on `asyncio` that handles many clients at the same time
- **Plain-text protocol** that works with `netcat` or `telnet`, so no special client is needed
- **LRU eviction** when the store reaches its key limit, with O(1) get, set and evict
- **Per-key TTLs** with lazy expiration on read plus a background sweep
- **Append-only log persistence**, so data survives restarts, including the remaining TTL
- **Log compaction** that runs automatically or on demand, using an atomic file swap so a crash can't corrupt the log
- **Crash tolerance**: a half-written last line in the log is detected and skipped
- **Python client** plus an interactive shell, `pykv-cli`
- **81 tests**, including end-to-end tests against a real server, run on GitHub Actions for Python 3.10 to 3.13

## Architecture

```mermaid
flowchart LR
    C1("pykv-cli") -->|TCP| S
    C2("netcat / telnet") -->|TCP| S
    C3("PyKVClient") -->|TCP| S

    subgraph pykv server
        S("server.py<br/>asyncio TCP server") --> P("protocol.py<br/>parse and encode")
        P --> H("commands.py<br/>CommandHandler")
        H --> ST("store.py<br/>KVStore")
        H --> A("persistence.py<br/>AppendOnlyLog")
        SW("background sweep") --> ST
    end

    A --> F(("pykv.aof"))
```

A request goes through the layers like this:

1. `server.py` reads one line from the socket.
2. `protocol.py` splits it into tokens, for example `SET greeting "hello world"` becomes the command `SET` with the arguments `greeting` and `hello world`.
3. `commands.py` checks the arguments, calls the store, and, if the command changed data, appends a record to the log.
4. The reply goes back through `protocol.py` and is written to the socket.

Each layer only knows about the one below it. The store has no idea there is a network, and the server has no idea how commands work. Because of this I could test each layer on its own.

### Project structure

```
pykv/
├── pykv/
│   ├── store.py         # KVStore: the data, LRU order, TTLs, stats
│   ├── protocol.py      # request parsing and reply encoding
│   ├── commands.py      # CommandHandler: validates and dispatches commands
│   ├── persistence.py   # AppendOnlyLog: write, replay and compact the log
│   ├── server.py        # asyncio TCP server and background expiry sweep
│   ├── client.py        # PyKVClient and the pykv-cli shell
│   └── cli.py           # pykv-server entry point and config flags
├── tests/               # pytest suite, one file per module
├── .github/workflows/   # CI
└── pyproject.toml
```

## Design decisions

These were the most interesting parts of the project, and most of them involved giving something up to get something else.

### LRU eviction with an OrderedDict

To evict the least recently used key I need to know the access order and update it on every read and write. The textbook answer is a hash map plus a doubly linked list. Python's `OrderedDict` is already implemented that way, and it has `move_to_end()` and `popitem(last=False)`, which are both O(1). So every access moves the key to the end, and when the store is full the first key is evicted.

The trade-off is that this is "true" LRU, and it costs a little work on every read. Redis uses an approximate LRU that samples a few random keys instead. That's cheaper at very large scale, but here the exact version is simple and fast enough.

### Two kinds of expiration

- **Lazy:** every access checks whether the key has expired and deletes it if so. This is cheap and means a client never sees an expired value.
- **Active:** lazy expiration alone would leak memory, because keys that are never read again would never be removed. The server runs a background task every second that removes expired keys. I keep a separate set of keys that have a TTL, so the sweep doesn't have to look at keys that can never expire.

### Absolute expiry timestamps

TTLs are stored as absolute wall-clock timestamps (`time.time()`), not as "seconds remaining". Relative TTLs cause a subtle bug: if a key had 60 seconds left and the server was down for 10 minutes, replaying the log would give the key a fresh 60 seconds. With absolute timestamps the key simply comes back as expired, and there's a test for exactly this case. `time.monotonic()` would have been better for measuring time inside one process, but it means nothing across restarts.

### Append-only log instead of snapshots

Every write is appended to `pykv.aof` as one JSON object per line:

```
{"op":"set","key":"user:1","value":"ada","expires_at":null}
{"op":"expire","key":"user:1","expires_at":1767225600.0}
{"op":"del","keys":["user:1"]}
```

On startup the file is replayed from top to bottom. I chose JSON lines over a binary format because I could open the file and read it while debugging, and escaping is handled for me.

By default the log is flushed after every write but not fsynced. That means a crash of the process loses nothing, but a power cut can lose the last moments of writes. `--fsync` makes every write durable, at a large cost in speed. This is the same choice Redis gives you with `appendfsync`.

Reads are never logged, and a `DEL` that didn't delete anything isn't logged either.

### Log compaction

An append-only log grows forever. Setting the same counter a million times leaves a million lines for one key. Compaction writes the current state of the store to a temporary file, fsyncs it, and then swaps it in with `os.replace`, which is atomic. If the process dies in the middle, the old log is still there and still valid.

Compaction runs automatically when the log has at least 1000 records and more than twice as many records as live keys. It can also be triggered with the `COMPACT` command. The snapshot is written oldest key first, so replaying it rebuilds the same LRU order.

### Handling a crash in the middle of a write

If the process is killed while writing a line, the log ends with a half-written line and no newline. On replay, an invalid last line without a newline is treated as an interrupted write: it is skipped with a warning. An invalid line anywhere else means the file is really corrupt. In that case the server refuses to start and reports the line number, instead of silently loading wrong data.

### Single-threaded asyncio server

All clients are served by one event loop, so commands run one at a time and never interleave. That means the store doesn't need fine-grained locking, and every command is atomic for free. This is also how Redis works. The store still uses a lock so it's safe to use from threads on its own.

The downside is that one slow operation blocks everyone. `KEYS` on a huge store and log compaction both run on the event loop. That's fine for this project, but it's the first thing I would change for heavier use (see Limitations).

Lines longer than 64 KB are rejected so a single client can't make the server buffer unlimited data.

## Getting started

Requires Python 3.10 or newer. There are no runtime dependencies.

```bash
cd pykv
python -m venv .venv
source .venv/bin/activate        # on Windows: .venv\Scripts\activate
pip install -e . pytest
```

### Run the server

```bash
pykv-server
```

By default it listens on `127.0.0.1:6380` and stores its log in `data/pykv.aof`. Useful flags:

| Flag | Default | Description |
|------|---------|-------------|
| `--host` | `127.0.0.1` | address to bind to |
| `--port` | `6380` | port to listen on |
| `--max-keys` | `10000` | start evicting LRU keys above this count |
| `--aof` | `data/pykv.aof` | path of the append-only log |
| `--no-persistence` | off | keep everything in memory only |
| `--fsync` | off | fsync after every write |
| `--log-level` | `INFO` | `DEBUG`, `INFO`, `WARNING` or `ERROR` |

You can also run it with `python -m pykv`.

### Talk to it with the shell

```
$ pykv-cli
connected to 127.0.0.1:6380, type QUIT or press Ctrl+D to exit
pykv> SET greeting "hello world" EX 60
OK
pykv> GET greeting
hello world
pykv> TTL greeting
(integer) 60
pykv> INCR visits
(integer) 1
pykv> KEYS *
1) greeting
2) visits
pykv> GET missing
(nil)
pykv> QUIT
OK
```

### Or with netcat

```bash
$ printf 'SET a 1\nGET a\nDBSIZE\n' | nc 127.0.0.1 6380
+OK
$1
:1
```

### Or from Python

```python
from pykv.client import PyKVClient

with PyKVClient("127.0.0.1", 6380) as kv:
    kv.set("session:42", "logged-in", ttl=300)
    print(kv.get("session:42"))   # logged-in
    print(kv.ttl("session:42"))   # 300
    kv.incr("page_views")
```

## Commands

| Command | Description | Reply |
|---------|-------------|-------|
| `PING` | health check, `PING msg` echoes the message | `PONG` or the message |
| `SET key value` | store a value | `OK` |
| `SET key value EX seconds` | store a value that expires | `OK` |
| `GET key` | read a value | the value or nil |
| `DEL key1 key2 ...` | delete one or more keys | number deleted |
| `EXISTS key` | check if a key exists | 1 or 0 |
| `EXPIRE key seconds` | add a TTL to an existing key | 1 or 0 if the key is missing |
| `TTL key` | seconds left | seconds, -1 if no TTL, -2 if missing |
| `INCR key` | add 1 to an integer value, starting from 0 | the new value |
| `KEYS pattern` | list keys matching a glob such as `user:*`, pattern is optional | list |
| `DBSIZE` | number of live keys | integer |
| `FLUSHDB` | delete everything | `OK` |
| `INFO` | hits, misses, evictions, expirations | list |
| `COMPACT` | compact the append-only log now | `OK` |
| `QUIT` | close the connection | `OK` |

Values with spaces go in double quotes, and `\"` and `\\` work inside quotes.

### Wire protocol

Every request is one line of text. Every reply starts with a character that tells the client what type follows. The idea comes from Redis' RESP, but kept as plain text:

| Prefix | Type | Example |
|--------|------|---------|
| `+` | simple string | `+OK` |
| `-` | error | `-ERR unknown command 'FOO'` |
| `:` | integer | `:42` |
| `$` | string value | `$hello world` |
| `_` | nil | `_` |
| `*` | array of N replies on the next N lines | `*2` |

## Running the tests

```bash
pytest -v
```

The tests use a fake clock that can be moved forward by hand, so TTL tests run instantly instead of calling `sleep()`. `tests/test_server.py` starts a real server on a random port in a background thread and talks to it over TCP. It covers quoting, multiple clients, `QUIT`, lines that are too long, and the background expiry sweep.

## Limitations

The main things I know are missing or simplified:

- **Values are single-line strings.** The protocol is line-based, so a value can't contain a newline. Real RESP sends the length first, so it can carry any bytes.
- **Compaction blocks the server.** It runs on the event loop. Redis forks a child process that writes the snapshot while the parent keeps serving.
- **`KEYS` is O(n)** and blocks while it runs, the same as in Redis. A cursor-based `SCAN` would fix this.
- **No replication, auth or clustering.** It's one process on one machine.
- **The memory limit is a key count, not bytes.** A few huge values can still use a lot of memory.
- **Expired keys count toward `max_keys`** until they are swept or accessed, so a key can sometimes be evicted while expired keys are still holding space.

## What I would build next

- Length-prefixed protocol so values can hold any bytes
- Background compaction in a separate process
- Memory limit in bytes, using `sys.getsizeof` as a rough estimate
- More data types, starting with lists and hashes
- `SCAN` with a cursor
- A simple benchmark script to measure operations per second and compare the `--fsync` modes

## What I learned

- Why Redis expires keys both lazily and actively, and what goes wrong with only one of them
- How `OrderedDict` gives O(1) LRU, and why the hash map plus linked list combination works
- That `os.replace` is atomic and is the standard way to update a file safely
- The real cost of `fsync`, and why databases make durability configurable
- How to structure an `asyncio` server and test it end to end without flaky sleeps
- That storing relative times in a persistent log is a bug waiting to happen

## License

MIT
