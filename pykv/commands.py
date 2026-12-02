"""Command dispatch.

``CommandHandler`` sits between the network layer and the store. It
validates arguments, calls the store, and writes every change to the
append-only log (if persistence is turned on).

Adding a new command means writing one ``_cmd_*`` method and registering it
in ``self._commands`` with its argument limits.
"""

from __future__ import annotations

import logging
from typing import Callable

from pykv.persistence import AppendOnlyLog
from pykv.protocol import OK, Error, Reply, SimpleString
from pykv.store import KVStore

logger = logging.getLogger(__name__)


class CommandError(Exception):
    """Raised by a command when the request is invalid."""


def _parse_positive_int(raw: str, what: str) -> int:
    try:
        number = int(raw)
    except ValueError:
        raise CommandError(f"{what} must be an integer") from None
    if number <= 0:
        raise CommandError(f"{what} must be greater than 0")
    return number


class CommandHandler:
    def __init__(self, store: KVStore, aof: AppendOnlyLog | None = None) -> None:
        self._store = store
        self._aof = aof
        # name -> (handler, min number of args, max number of args or None)
        self._commands: dict[str, tuple[Callable[[list[str]], Reply], int, int | None]] = {
            "PING": (self._cmd_ping, 0, 1),
            "SET": (self._cmd_set, 2, 4),
            "GET": (self._cmd_get, 1, 1),
            "DEL": (self._cmd_del, 1, None),
            "EXISTS": (self._cmd_exists, 1, 1),
            "EXPIRE": (self._cmd_expire, 2, 2),
            "TTL": (self._cmd_ttl, 1, 1),
            "INCR": (self._cmd_incr, 1, 1),
            "KEYS": (self._cmd_keys, 0, 1),
            "DBSIZE": (self._cmd_dbsize, 0, 0),
            "FLUSHDB": (self._cmd_flushdb, 0, 0),
            "INFO": (self._cmd_info, 0, 0),
            "COMPACT": (self._cmd_compact, 0, 0),
        }

    @property
    def command_names(self) -> list[str]:
        return sorted(self._commands)

    def execute(self, tokens: list[str]) -> Reply:
        if not tokens:
            return Error("empty command")
        name, args = tokens[0].upper(), tokens[1:]
        spec = self._commands.get(name)
        if spec is None:
            return Error(f"unknown command '{name}'")
        func, min_args, max_args = spec
        if len(args) < min_args or (max_args is not None and len(args) > max_args):
            return Error(f"wrong number of arguments for '{name}'")
        try:
            return func(args)
        except CommandError as exc:
            return Error(str(exc))

    # ------------------------------------------------------------------ #
    # Persistence helpers
    # ------------------------------------------------------------------ #

    def _log(self, record: dict) -> None:
        if self._aof is None:
            return
        self._aof.append(record)
        if self._aof.needs_rewrite(live_keys=len(self._store)):
            logger.info("append-only log is getting large, compacting it")
            self._aof.rewrite(self._store.snapshot())

    # ------------------------------------------------------------------ #
    # Commands
    # ------------------------------------------------------------------ #

    def _cmd_ping(self, args: list[str]) -> Reply:
        return args[0] if args else SimpleString("PONG")

    def _cmd_set(self, args: list[str]) -> Reply:
        key, value = args[0], args[1]
        ttl = None
        if len(args) == 3:
            raise CommandError("syntax error, expected SET key value EX seconds")
        if len(args) == 4:
            if args[2].upper() != "EX":
                raise CommandError("syntax error, expected SET key value EX seconds")
            ttl = _parse_positive_int(args[3], "expire time")
        self._store.set(key, value, ttl=ttl)
        self._log({"op": "set", "key": key, "value": value, "expires_at": self._store.deadline(key)})
        return OK

    def _cmd_get(self, args: list[str]) -> Reply:
        return self._store.get(args[0])

    def _cmd_del(self, args: list[str]) -> Reply:
        removed = self._store.delete(*args)
        if removed:
            self._log({"op": "del", "keys": args})
        return removed

    def _cmd_exists(self, args: list[str]) -> Reply:
        return int(self._store.exists(args[0]))

    def _cmd_expire(self, args: list[str]) -> Reply:
        key = args[0]
        seconds = _parse_positive_int(args[1], "expire time")
        if not self._store.expire(key, seconds):
            return 0
        self._log({"op": "expire", "key": key, "expires_at": self._store.deadline(key)})
        return 1

    def _cmd_ttl(self, args: list[str]) -> Reply:
        return self._store.ttl(args[0])

    def _cmd_incr(self, args: list[str]) -> Reply:
        key = args[0]
        try:
            new_value = self._store.incr(key)
        except ValueError as exc:
            raise CommandError(str(exc)) from None
        self._log({"op": "set", "key": key, "value": str(new_value), "expires_at": self._store.deadline(key)})
        return new_value

    def _cmd_keys(self, args: list[str]) -> Reply:
        pattern = args[0] if args else "*"
        return self._store.keys(pattern)

    def _cmd_dbsize(self, args: list[str]) -> Reply:
        return len(self._store.keys())

    def _cmd_flushdb(self, args: list[str]) -> Reply:
        self._store.flush()
        self._log({"op": "flush"})
        return OK

    def _cmd_info(self, args: list[str]) -> Reply:
        stats = self._store.stats
        return [
            f"keys:{len(self._store)}",
            f"max_keys:{self._store.max_keys}",
            f"hits:{stats.hits}",
            f"misses:{stats.misses}",
            f"evictions:{stats.evictions}",
            f"expired:{stats.expired}",
            f"persistence:{'on' if self._aof else 'off'}",
        ]

    def _cmd_compact(self, args: list[str]) -> Reply:
        if self._aof is None:
            raise CommandError("persistence is disabled")
        self._aof.rewrite(self._store.snapshot())
        return OK
