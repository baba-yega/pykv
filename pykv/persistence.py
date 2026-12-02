"""Append-only log (AOF) persistence.

Every write command is appended to a file as one JSON object per line::

    {"op":"set","key":"user:1","value":"ada","expires_at":null}
    {"op":"expire","key":"user:1","expires_at":1767225600.0}
    {"op":"del","keys":["user:1"]}

On startup the file is replayed from top to bottom to rebuild the store.

Because the log only ever grows, it is compacted ("rewritten") from time to
time: the current contents of the store are written to a temporary file,
which then atomically replaces the old log with ``os.replace``. If the
process crashes halfway through a rewrite, the old log is still intact.
"""

from __future__ import annotations

import json
import logging
import os
from pathlib import Path
from typing import IO, Iterable

from pykv.store import KVStore

logger = logging.getLogger(__name__)


class CorruptLogError(Exception):
    """Raised when the log contains a line that cannot be understood."""


class AppendOnlyLog:
    def __init__(
        self,
        path: str | os.PathLike,
        fsync: bool = False,
        rewrite_min_records: int = 1000,
        rewrite_growth_factor: int = 2,
    ) -> None:
        """
        :param path: where the log file lives.
        :param fsync: call ``os.fsync`` after every write. Safer, but much slower.
        :param rewrite_min_records: never auto-compact a log smaller than this.
        :param rewrite_growth_factor: auto-compact once the log has this many
            times more records than there are live keys.
        """
        self.path = Path(path)
        self._fsync = fsync
        self._rewrite_min_records = rewrite_min_records
        self._rewrite_growth_factor = rewrite_growth_factor
        self._file: IO[str] | None = None
        self.record_count = 0

    # ------------------------------------------------------------------ #
    # Startup
    # ------------------------------------------------------------------ #

    def replay(self, store: KVStore) -> int:
        """Apply every record in the log to ``store``. Returns the number applied."""
        if not self.path.exists():
            return 0

        with self.path.open("r", encoding="utf-8") as f:
            lines = f.readlines()

        applied = 0
        for line_number, line in enumerate(lines, start=1):
            if not line.strip():
                continue
            try:
                record = json.loads(line)
            except json.JSONDecodeError:
                is_last_line = line_number == len(lines)
                if is_last_line and not line.endswith("\n"):
                    # The process most likely crashed in the middle of a write.
                    # Everything before this line is fine, so skip it.
                    logger.warning("ignoring incomplete last line in %s", self.path)
                    break
                raise CorruptLogError(f"{self.path}:{line_number}: invalid JSON") from None
            self._apply(store, record, line_number)
            applied += 1

        self.record_count = applied
        return applied

    def _apply(self, store: KVStore, record: dict, line_number: int) -> None:
        op = record.get("op")
        try:
            if op == "set":
                store.restore(record["key"], record["value"], record.get("expires_at"))
            elif op == "del":
                store.delete(*record["keys"])
            elif op == "expire":
                store.expire_at(record["key"], record["expires_at"])
            elif op == "flush":
                store.flush()
            else:
                raise CorruptLogError(f"{self.path}:{line_number}: unknown op {op!r}")
        except KeyError as exc:
            raise CorruptLogError(f"{self.path}:{line_number}: missing field {exc}") from None

    # ------------------------------------------------------------------ #
    # Writing
    # ------------------------------------------------------------------ #

    def open(self) -> None:
        self.path.parent.mkdir(parents=True, exist_ok=True)
        self._file = self.path.open("a", encoding="utf-8")

    def append(self, record: dict) -> None:
        if self._file is None:
            raise RuntimeError("log is not open, call open() first")
        self._file.write(json.dumps(record, separators=(",", ":")) + "\n")
        self._file.flush()
        if self._fsync:
            os.fsync(self._file.fileno())
        self.record_count += 1

    def needs_rewrite(self, live_keys: int) -> bool:
        if self.record_count < self._rewrite_min_records:
            return False
        return self.record_count > live_keys * self._rewrite_growth_factor

    def rewrite(self, entries: Iterable[tuple[str, str, float | None]]) -> None:
        """Replace the log with the minimal set of records for ``entries``."""
        tmp_path = self.path.with_name(self.path.name + ".tmp")
        count = 0
        with tmp_path.open("w", encoding="utf-8") as tmp:
            for key, value, expires_at in entries:
                record = {"op": "set", "key": key, "value": value, "expires_at": expires_at}
                tmp.write(json.dumps(record, separators=(",", ":")) + "\n")
                count += 1
            tmp.flush()
            os.fsync(tmp.fileno())

        was_open = self._file is not None
        self.close()
        os.replace(tmp_path, self.path)
        if was_open:
            self.open()

        logger.info("compacted %s down to %d records (was %d)", self.path, count, self.record_count)
        self.record_count = count

    def close(self) -> None:
        if self._file is not None:
            self._file.close()
            self._file = None
