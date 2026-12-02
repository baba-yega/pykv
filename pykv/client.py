"""A small blocking client and an interactive shell (``pykv-cli``)."""

from __future__ import annotations

import argparse
import socket
from typing import Any

_NEEDS_QUOTES = set(" \t\"'\\")


class ResponseError(Exception):
    """The server answered with an error."""


def _quote(token: str) -> str:
    if token and not (_NEEDS_QUOTES & set(token)):
        return token
    escaped = token.replace("\\", "\\\\").replace('"', '\\"')
    return f'"{escaped}"'


class PyKVClient:
    def __init__(self, host: str = "127.0.0.1", port: int = 6380, timeout: float = 5.0) -> None:
        self._sock = socket.create_connection((host, port), timeout=timeout)
        self._file = self._sock.makefile("rw", encoding="utf-8", newline="\n")

    def __enter__(self) -> "PyKVClient":
        return self

    def __exit__(self, *exc_info: object) -> None:
        self.close()

    def close(self) -> None:
        self._file.close()
        self._sock.close()

    # ------------------------------------------------------------------ #
    # Low level
    # ------------------------------------------------------------------ #

    def send_line(self, line: str) -> Any:
        """Send a raw request line and return the decoded reply."""
        self._file.write(line.rstrip("\n") + "\n")
        self._file.flush()
        return self._read_reply()

    def execute(self, *parts: str) -> Any:
        """Send a command, quoting arguments that need it."""
        return self.send_line(" ".join(_quote(str(part)) for part in parts))

    def _read_reply(self) -> Any:
        line = self._file.readline()
        if not line:
            raise ConnectionError("server closed the connection")
        line = line.rstrip("\n")
        prefix, body = line[:1], line[1:]
        if prefix == "+":
            return body
        if prefix == "-":
            raise ResponseError(body.removeprefix("ERR "))
        if prefix == ":":
            return int(body)
        if prefix == "$":
            return body
        if prefix == "_":
            return None
        if prefix == "*":
            return [self._read_reply() for _ in range(int(body))]
        raise ResponseError(f"unexpected reply from server: {line!r}")

    # ------------------------------------------------------------------ #
    # Convenience methods
    # ------------------------------------------------------------------ #

    def ping(self) -> str:
        return self.execute("PING")

    def set(self, key: str, value: str, ttl: int | None = None) -> str:
        if ttl is None:
            return self.execute("SET", key, value)
        return self.execute("SET", key, value, "EX", str(ttl))

    def get(self, key: str) -> str | None:
        return self.execute("GET", key)

    def delete(self, *keys: str) -> int:
        return self.execute("DEL", *keys)

    def incr(self, key: str) -> int:
        return self.execute("INCR", key)

    def ttl(self, key: str) -> int:
        return self.execute("TTL", key)

    def keys(self, pattern: str = "*") -> list[str]:
        return self.execute("KEYS", pattern)


def _format(reply: Any, indent: int = 0) -> str:
    pad = " " * indent
    if reply is None:
        return f"{pad}(nil)"
    if isinstance(reply, int):
        return f"{pad}(integer) {reply}"
    if isinstance(reply, list):
        if not reply:
            return f"{pad}(empty list)"
        return "\n".join(f"{pad}{i}) {_format(item).lstrip()}" for i, item in enumerate(reply, start=1))
    return f"{pad}{reply}"


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(prog="pykv-cli", description="Interactive shell for pykv.")
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, default=6380)
    args = parser.parse_args(argv)

    try:
        client = PyKVClient(args.host, args.port)
    except OSError as exc:
        print(f"could not connect to {args.host}:{args.port}: {exc}")
        raise SystemExit(1)

    print(f"connected to {args.host}:{args.port}, type QUIT or press Ctrl+D to exit")
    with client:
        while True:
            try:
                line = input("pykv> ").strip()
            except (EOFError, KeyboardInterrupt):
                print()
                break
            if not line:
                continue
            try:
                reply = client.send_line(line)
            except ResponseError as exc:
                print(f"(error) {exc}")
                continue
            except ConnectionError:
                print("connection closed by server")
                break
            print(_format(reply))
            if line.upper() == "QUIT":
                break


if __name__ == "__main__":
    main()
