#!/usr/bin/env python3
"""Isolated Telegram polling worker.

Runs in its own OS process so a stalled gateway event loop cannot
back up Telegram's long-poll. For each Update received, writes
update.to_dict() as JSON atomically to ${TG_SPOOL_DIR}/inbox/.
Touches ${TG_HEARTBEAT_PATH} every ~30s.

Required env:
  HERMES_TELEGRAM_BOT_TOKEN  Bot API token (NEVER passed via argv)
  TG_SPOOL_DIR               Spool root (e.g. /opt/data/.tg-spool)
  TG_HEARTBEAT_PATH          File to mtime-touch (e.g. ${TG_SPOOL_DIR}/heartbeat)

Optional:
  TG_ALLOWED_UPDATES         Comma list, default: all types
  HERMES_TELEGRAM_HTTP_*     Same HTTPX tunables as parent process

Reference: OpenClaw 2026.5.12 PR #81746 (isolated polling worker pattern).
"""
from __future__ import annotations

import asyncio
import json
import logging
import os
import signal
import sys
import tempfile
from pathlib import Path

from telegram import Update
from telegram.ext import Application, TypeHandler
from telegram.request import HTTPXRequest

logging.basicConfig(
    level=logging.INFO,
    stream=sys.stderr,
    format="%(asctime)s %(levelname)s tg-worker %(message)s",
)
log = logging.getLogger("tg-worker")


def _env_int(name: str, default: int) -> int:
    try:
        return int(os.getenv(name, str(default)))
    except (TypeError, ValueError):
        return default


def _env_float(name: str, default: float) -> float:
    try:
        return float(os.getenv(name, str(default)))
    except (TypeError, ValueError):
        return default


def _atomic_write_update(inbox: Path, update: Update) -> None:
    payload = json.dumps(update.to_dict(), ensure_ascii=False, separators=(",", ":"))
    fd, tmp_name = tempfile.mkstemp(prefix=f".{update.update_id}.", suffix=".tmp", dir=str(inbox))
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as f:
            f.write(payload)
            f.flush()
            os.fsync(f.fileno())
        # zero-pad update_id so lexicographic sort == numeric sort
        final = inbox / f"{update.update_id:020d}.json"
        os.rename(tmp_name, final)
    except Exception:
        try:
            os.unlink(tmp_name)
        except OSError:
            pass
        raise


async def _heartbeat_loop(path: Path, stop: asyncio.Event) -> None:
    while not stop.is_set():
        try:
            path.touch()
        except Exception as e:
            log.warning("heartbeat touch failed: %s", e)
        try:
            await asyncio.wait_for(stop.wait(), timeout=30.0)
        except asyncio.TimeoutError:
            pass


async def main_async() -> int:
    token = os.environ.get("HERMES_TELEGRAM_BOT_TOKEN")
    spool_root = os.environ.get("TG_SPOOL_DIR")
    heartbeat_path = os.environ.get("TG_HEARTBEAT_PATH")
    if not token or not spool_root or not heartbeat_path:
        log.error("missing required env (HERMES_TELEGRAM_BOT_TOKEN, TG_SPOOL_DIR, TG_HEARTBEAT_PATH)")
        return 2

    spool = Path(spool_root)
    inbox = spool / "inbox"
    for d in (inbox, spool / "processing", spool / "done", spool / "dlq"):
        d.mkdir(parents=True, exist_ok=True)

    request_kwargs = dict(
        connection_pool_size=_env_int("HERMES_TELEGRAM_HTTP_POOL_SIZE", 512),
        pool_timeout=_env_float("HERMES_TELEGRAM_HTTP_POOL_TIMEOUT", 8.0),
        connect_timeout=_env_float("HERMES_TELEGRAM_HTTP_CONNECT_TIMEOUT", 10.0),
        read_timeout=_env_float("HERMES_TELEGRAM_HTTP_READ_TIMEOUT", 20.0),
        write_timeout=_env_float("HERMES_TELEGRAM_HTTP_WRITE_TIMEOUT", 20.0),
    )
    app = (
        Application.builder()
        .token(token)
        .request(HTTPXRequest(**request_kwargs))
        .get_updates_request(HTTPXRequest(**request_kwargs))
        .build()
    )

    async def _spool_handler(update: object, context: object) -> None:
        if not isinstance(update, Update):
            return
        try:
            await asyncio.to_thread(_atomic_write_update, inbox, update)
        except Exception:
            log.exception("failed to spool update %r", getattr(update, "update_id", None))

    app.add_handler(TypeHandler(Update, _spool_handler))

    stop_event = asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGTERM, signal.SIGINT):
        try:
            loop.add_signal_handler(sig, stop_event.set)
        except NotImplementedError:
            pass

    hb_task = asyncio.create_task(_heartbeat_loop(Path(heartbeat_path), stop_event))

    allowed_env = os.getenv("TG_ALLOWED_UPDATES", "").strip()
    allowed = [s.strip() for s in allowed_env.split(",") if s.strip()] or Update.ALL_TYPES

    await app.initialize()
    await app.start()
    try:
        await app.bot.delete_webhook(drop_pending_updates=False)
    except Exception:
        log.warning("delete_webhook failed (continuing)", exc_info=True)
    await app.updater.start_polling(
        allowed_updates=allowed,
        drop_pending_updates=False,
    )
    log.info("polling started; spooling to %s", inbox)

    try:
        await stop_event.wait()
    finally:
        log.info("shutting down")
        hb_task.cancel()
        try:
            await app.updater.stop()
        except Exception:
            log.warning("updater.stop failed", exc_info=True)
        try:
            await app.stop()
        except Exception:
            pass
        try:
            await app.shutdown()
        except Exception:
            pass
    return 0


def main() -> None:
    sys.exit(asyncio.run(main_async()))


if __name__ == "__main__":
    main()
