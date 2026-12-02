"""Command line entry point for running the server."""

from __future__ import annotations

import argparse
import asyncio
import logging
import signal

from pykv.commands import CommandHandler
from pykv.persistence import AppendOnlyLog
from pykv.server import PyKVServer
from pykv.store import KVStore

logger = logging.getLogger("pykv")


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(prog="pykv-server", description="Run the pykv key-value server.")
    parser.add_argument("--host", default="127.0.0.1", help="address to bind to (default: 127.0.0.1)")
    parser.add_argument("--port", type=int, default=6380, help="port to listen on (default: 6380)")
    parser.add_argument("--max-keys", type=int, default=10_000, help="evict LRU keys above this (default: 10000)")
    parser.add_argument("--aof", default="data/pykv.aof", help="path of the append-only log")
    parser.add_argument("--no-persistence", action="store_true", help="keep data in memory only")
    parser.add_argument("--fsync", action="store_true", help="fsync the log after every write (slower, safer)")
    parser.add_argument("--log-level", default="INFO", choices=["DEBUG", "INFO", "WARNING", "ERROR"])
    return parser.parse_args(argv)


async def _serve(server: PyKVServer) -> None:
    # Stop cleanly on Ctrl+C or SIGTERM (what `docker stop` and systemd send).
    stop_event = asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        try:
            loop.add_signal_handler(sig, stop_event.set)
        except (NotImplementedError, RuntimeError):
            pass  # not supported on Windows, Ctrl+C still raises KeyboardInterrupt there

    await server.start()
    try:
        await stop_event.wait()
        logger.info("shutting down")
    finally:
        await server.stop()


def main(argv: list[str] | None = None) -> None:
    args = parse_args(argv)
    logging.basicConfig(level=args.log_level, format="%(asctime)s %(levelname)-7s %(name)s: %(message)s")

    store = KVStore(max_keys=args.max_keys)
    aof = None
    if not args.no_persistence:
        aof = AppendOnlyLog(args.aof, fsync=args.fsync)
        replayed = aof.replay(store)
        logger.info("replayed %d records from %s, %d keys loaded", replayed, aof.path, len(store))
        aof.open()

    handler = CommandHandler(store, aof)
    server = PyKVServer(handler, store, host=args.host, port=args.port)

    try:
        asyncio.run(_serve(server))
    except KeyboardInterrupt:
        logger.info("shutting down")
    finally:
        if aof is not None:
            aof.close()


if __name__ == "__main__":
    main()
