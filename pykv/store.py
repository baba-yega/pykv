"""The core in-memory store.

Design notes:

* Keys live in an ``OrderedDict``. Every read or write moves the key to the
  end, so the first item is always the least recently used one. That gives
  O(1) get, set and eviction without writing a linked list by hand.
* Expiration is handled two ways, similar to Redis:
    - lazily: every access checks whether the key has expired, and
    - actively: ``sweep_expired()`` is called periodically by the server to
      clean up keys that nobody reads anymore.
* Expiry times are stored as absolute wall-clock timestamps (``time.time()``)
  rather than relative TTLs, so they still mean the same thing after the
  append-only log is replayed on restart.
"""

from __future__ import annotations

import fnmatch
import math
import threading
import time
from collections import OrderedDict
from dataclasses import dataclass
from typing import Callable

Clock = Callable[[], float]


@dataclass
class _Entry:
    value: str
    expires_at: float | None = None


@dataclass
class StoreStats:
    hits: int = 0
    misses: int = 0
    evictions: int = 0
    expired: int = 0


class KVStore:
    """Thread-safe string key-value store with LRU eviction and per-key TTLs."""

    def __init__(self, max_keys: int = 10_000, clock: Clock = time.time) -> None:
        if max_keys < 1:
            raise ValueError("max_keys must be at least 1")
        self._data: OrderedDict[str, _Entry] = OrderedDict()
        # Keys that have a TTL. Keeping them separately means the active
        # sweep does not have to scan keys that can never expire.
        self._expiring: set[str] = set()
        self._max_keys = max_keys
        self._clock = clock
        self._lock = threading.RLock()
        self.stats = StoreStats()

    @property
    def max_keys(self) -> int:
        return self._max_keys

    def __len__(self) -> int:
        # Note: this can include expired keys that have not been swept yet.
        return len(self._data)

    # ------------------------------------------------------------------ #
    # Internal helpers (caller must hold the lock)
    # ------------------------------------------------------------------ #

    def _get_live(self, key: str) -> _Entry | None:
        """Return the entry for ``key`` if it exists and has not expired."""
        entry = self._data.get(key)
        if entry is None:
            return None
        if entry.expires_at is not None and entry.expires_at <= self._clock():
            self._remove(key)
            self.stats.expired += 1
            return None
        return entry

    def _remove(self, key: str) -> None:
        self._data.pop(key, None)
        self._expiring.discard(key)

    def _insert(self, key: str, entry: _Entry) -> None:
        self._data[key] = entry
        self._data.move_to_end(key)
        if entry.expires_at is None:
            self._expiring.discard(key)
        else:
            self._expiring.add(key)

        while len(self._data) > self._max_keys:
            evicted_key, _ = self._data.popitem(last=False)
            self._expiring.discard(evicted_key)
            self.stats.evictions += 1

    # ------------------------------------------------------------------ #
    # Public API
    # ------------------------------------------------------------------ #

    def set(self, key: str, value: str, ttl: float | None = None) -> None:
        """Store ``value`` under ``key``. ``ttl`` is in seconds."""
        if ttl is not None and ttl <= 0:
            raise ValueError("ttl must be a positive number")
        with self._lock:
            expires_at = None if ttl is None else self._clock() + ttl
            self._insert(key, _Entry(value, expires_at))

    def restore(self, key: str, value: str, expires_at: float | None) -> None:
        """Insert a key with an absolute expiry time (used when replaying the log).

        If the key already expired while the server was down, any older value
        is removed and nothing is inserted.
        """
        with self._lock:
            if expires_at is not None and expires_at <= self._clock():
                self._remove(key)
                return
            self._insert(key, _Entry(value, expires_at))

    def get(self, key: str) -> str | None:
        with self._lock:
            entry = self._get_live(key)
            if entry is None:
                self.stats.misses += 1
                return None
            self.stats.hits += 1
            self._data.move_to_end(key)
            return entry.value

    def delete(self, *keys: str) -> int:
        """Delete keys and return how many actually existed."""
        with self._lock:
            removed = 0
            for key in keys:
                if self._get_live(key) is not None:
                    self._remove(key)
                    removed += 1
            return removed

    def exists(self, key: str) -> bool:
        with self._lock:
            return self._get_live(key) is not None

    def expire(self, key: str, seconds: float) -> bool:
        """Set a TTL on an existing key. Returns False if the key does not exist."""
        with self._lock:
            return self.expire_at(key, self._clock() + seconds)

    def expire_at(self, key: str, timestamp: float) -> bool:
        """Set an absolute expiry time on an existing key."""
        with self._lock:
            entry = self._get_live(key)
            if entry is None:
                return False
            if timestamp <= self._clock():
                self._remove(key)
                self.stats.expired += 1
                return True
            entry.expires_at = timestamp
            self._expiring.add(key)
            return True

    def deadline(self, key: str) -> float | None:
        """Return the absolute expiry timestamp of a key, or None."""
        with self._lock:
            entry = self._get_live(key)
            return None if entry is None else entry.expires_at

    def ttl(self, key: str) -> int:
        """Remaining time to live in whole seconds.

        Follows the Redis convention: -2 if the key does not exist and -1 if
        the key exists but has no expiry.
        """
        with self._lock:
            entry = self._get_live(key)
            if entry is None:
                return -2
            if entry.expires_at is None:
                return -1
            return max(0, math.ceil(entry.expires_at - self._clock()))

    def incr(self, key: str, amount: int = 1) -> int:
        """Increment an integer value. Missing keys start at 0. Keeps any TTL."""
        with self._lock:
            entry = self._get_live(key)
            if entry is None:
                current, expires_at = 0, None
            else:
                try:
                    current = int(entry.value)
                except ValueError:
                    raise ValueError("value is not an integer") from None
                expires_at = entry.expires_at
            new_value = current + amount
            self._insert(key, _Entry(str(new_value), expires_at))
            return new_value

    def keys(self, pattern: str = "*") -> list[str]:
        """Return live keys matching a glob pattern (``*``, ``?``, ``[abc]``)."""
        with self._lock:
            result = []
            for key in list(self._data):
                if self._get_live(key) is not None and fnmatch.fnmatchcase(key, pattern):
                    result.append(key)
            return result

    def flush(self) -> None:
        with self._lock:
            self._data.clear()
            self._expiring.clear()

    def sweep_expired(self) -> int:
        """Remove every key whose TTL has passed. Returns the number removed."""
        with self._lock:
            now = self._clock()
            removed = 0
            for key in list(self._expiring):
                entry = self._data.get(key)
                if entry is not None and entry.expires_at is not None and entry.expires_at <= now:
                    self._remove(key)
                    removed += 1
            self.stats.expired += removed
            return removed

    def snapshot(self) -> list[tuple[str, str, float | None]]:
        """Return ``(key, value, expires_at)`` for all live keys.

        Items come back oldest first, so replaying them in order rebuilds the
        same LRU order.
        """
        with self._lock:
            self.sweep_expired()
            return [(key, entry.value, entry.expires_at) for key, entry in self._data.items()]
