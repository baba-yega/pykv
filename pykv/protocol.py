"""Wire protocol: parsing requests and encoding replies.

Requests are one line of text. Tokens are separated by spaces and can be
wrapped in double quotes when they contain spaces::

    SET greeting "hello world" EX 60

Replies borrow the prefix idea from Redis' RESP format but stay plain text,
so you can talk to the server with netcat or telnet:

    ``+OK``        simple string
    ``-ERR msg``   error
    ``:42``        integer
    ``$value``     string value
    ``_``          nil (key not found)
    ``*2``         array, followed by 2 more replies on the next lines
"""

from __future__ import annotations

import shlex
from dataclasses import dataclass
from typing import Union


class ProtocolError(Exception):
    """Raised when a request line cannot be parsed."""


@dataclass(frozen=True)
class SimpleString:
    value: str


@dataclass(frozen=True)
class Error:
    message: str


Reply = Union[SimpleString, Error, int, str, None, list]

OK = SimpleString("OK")


def parse_command(line: str) -> list[str]:
    """Split a request line into tokens. The command name is upper-cased."""
    line = line.strip()
    if not line:
        return []
    try:
        tokens = shlex.split(line)
    except ValueError as exc:
        raise ProtocolError(f"could not parse command: {exc}") from exc
    if not tokens:
        return []
    tokens[0] = tokens[0].upper()
    return tokens


def encode_reply(reply: Reply) -> str:
    """Turn a reply object into the text that gets sent over the socket."""
    if isinstance(reply, SimpleString):
        return f"+{reply.value}\n"
    if isinstance(reply, Error):
        return f"-ERR {reply.message}\n"
    if reply is None:
        return "_\n"
    if isinstance(reply, bool):
        # bool is a subclass of int, so it has to be checked first.
        return f":{int(reply)}\n"
    if isinstance(reply, int):
        return f":{reply}\n"
    if isinstance(reply, str):
        return f"${reply}\n"
    if isinstance(reply, list):
        return f"*{len(reply)}\n" + "".join(encode_reply(item) for item in reply)
    raise TypeError(f"cannot encode reply of type {type(reply).__name__}")
