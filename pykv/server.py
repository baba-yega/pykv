"""TCP server built on asyncio.

The server runs on a single thread with an event loop. Each connected client
gets its own coroutine, so many clients can be connected at the same time,
but commands are executed one at a time. That means the store never sees two
commands at once, which keeps things simple (Redis makes the same choice).
"""

from __future__ import annotations

import asyncio
import contextlib
import logging

from pykv.commands import CommandHandler
from pykv.protocol import OK, Error, ProtocolError, encode_reply, parse_command
from pykv.store import KVStore

logger = logging.getLogger(__name__)

DEFAULT_MAX_LINE_BYTES = 64 * 1024


class PyKVServer:
    def __init__(
        self,
        handler: CommandHandler,
        store: KVStore,
        host: str = "127.0.0.1",
        port: int = 6380,
        sweep_interval: float = 1.0,
        max_line_bytes: int = DEFAULT_MAX_LINE_BYTES,
    ) -> None:
        self._handler = handler
        self._store = store
        self._host = host
        self._port = port
        self._sweep_interval = sweep_interval
        self._max_line_bytes = max_line_bytes
        self._server: asyncio.Server | None = None
        self._sweeper: asyncio.Task | None = None
        self.connected_clients = 0

    @property
    def port(self) -> int:
        """The port actually in use (useful when started with port 0)."""
        if self._server is None:
            return self._port
        return self._server.sockets[0].getsockname()[1]

    async def start(self) -> None:
        self._server = await asyncio.start_server(
            self._handle_client, self._host, self._port, limit=self._max_line_bytes
        )
        self._sweeper = asyncio.create_task(self._sweep_loop())
        logger.info("pykv listening on %s:%d", self._host, self.port)

    async def serve_forever(self) -> None:
        if self._server is None:
            await self.start()
        assert self._server is not None
        async with self._server:
            await self._server.serve_forever()

    async def stop(self) -> None:
        if self._sweeper is not None:
            self._sweeper.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await self._sweeper
        if self._server is not None:
            self._server.close()
            await self._server.wait_closed()

    async def _sweep_loop(self) -> None:
        """Actively remove expired keys that nobody is reading anymore."""
        while True:
            await asyncio.sleep(self._sweep_interval)
            removed = self._store.sweep_expired()
            if removed:
                logger.debug("swept %d expired keys", removed)

    async def _handle_client(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        peer = writer.get_extra_info("peername")
        self.connected_clients += 1
        logger.info("client connected: %s", peer)
        try:
            while True:
                try:
                    raw = await reader.readline()
                except ValueError:
                    # asyncio raises ValueError when a line is longer than the limit.
                    writer.write(encode_reply(Error("line too long")).encode())
                    await writer.drain()
                    break

                if not raw:
                    break  # client disconnected

                try:
                    tokens = parse_command(raw.decode("utf-8"))
                except UnicodeDecodeError:
                    reply = Error("request is not valid UTF-8")
                except ProtocolError as exc:
                    reply = Error(str(exc))
                else:
                    if not tokens:
                        continue
                    if tokens[0] == "QUIT":
                        writer.write(encode_reply(OK).encode())
                        await writer.drain()
                        break
                    reply = self._handler.execute(tokens)

                writer.write(encode_reply(reply).encode())
                await writer.drain()
        except ConnectionError:
            pass
        finally:
            self.connected_clients -= 1
            logger.info("client disconnected: %s", peer)
            writer.close()
            with contextlib.suppress(ConnectionError):
                await writer.wait_closed()
